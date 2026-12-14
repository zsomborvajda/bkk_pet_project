# Databricks notebook source
# MAGIC %md
# MAGIC # GTFS-realtime: bronze → silver
# MAGIC
# MAGIC A `bronze.gtfs_rt_*` táblákból streamként (`availableNow`) olvas, csak az új sorokat dolgozza fel,
# MAGIC és `MERGE`-dzsel írja a silver táblákat, így ismételt futtatásnál sem keletkezik duplikátum.
# MAGIC
# MAGIC | tábla | egy sor | duplikációszűrés kulcsa |
# MAGIC |---|---|---|
# MAGIC | `silver.vehicle_positions` | egy jármű egy jelentése | `vehicle_id` + `vehicle_ts` |
# MAGIC | `silver.trip_updates` | egy járat egy megállójának előrejelzése, csak ha változott | járat + megálló + előrejelzett idők + státuszok |
# MAGIC | `silver.alerts` | egy forgalmi hír (`first_seen_ts` / `last_seen_ts`) | `alert_id` |
# MAGIC | `silver.alert_active_periods` | egy hír egy érvényességi időszaka | a hír legfrissebb állapota írja felül |
# MAGIC | `silver.alert_informed_entities` | egy hír egy érintett viszonylata / megállója / járata | a hír legfrissebb állapota írja felül |
# MAGIC
# MAGIC A `trip_updates` késésszámításához a `silver.stop_times` tábla kell
# MAGIC (`bkk_silver_gtfs_static_fadam` notebook). A BKK nem küld késést, csak előrejelzett időpontot,
# MAGIC ezért a késés = előrejelzett idő − menetrend szerinti idő.
# MAGIC Minden időbélyeg UTC.

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")

CATALOG = f"bkk_{ENV}"
BRONZE = f"`{CATALOG}`.`bronze`"
SILVER = f"`{CATALOG}`.`silver`"
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/landing/_checkpoints/silver"

spark.conf.set("spark.sql.session.timeZone", "UTC")

if not spark.catalog.tableExists(f"{CATALOG}.silver.stop_times"):
    raise RuntimeError(
        f"Hiányzik a {CATALOG}.silver.stop_times tábla. Előbb futtasd a bkk_gtfs_static_fadam "
        "és a bkk_silver_gtfs_static_fadam notebookot."
    )
print(f"env={ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver táblák létrehozása

# COMMAND ----------

DDL = [
    f"""
    CREATE TABLE IF NOT EXISTS {SILVER}.vehicle_positions (
        vehicle_ts TIMESTAMP COMMENT 'a jármű saját jelentésének ideje',
        vehicle_id STRING,
        vehicle_label STRING COMMENT 'a járművön kijelzett célállomás felirat',
        license_plate STRING,
        trip_id STRING,
        route_id STRING,
        trip_start_date DATE COMMENT 'a járat szolgáltatási napja',
        lat DOUBLE,
        lon DOUBLE,
        bearing DOUBLE COMMENT 'haladási irány fokban',
        speed_kmh DOUBLE COMMENT 'NULL, ha a forrás nem küldött sebességet',
        stop_id STRING COMMENT 'a jelenlegi vagy következő megálló',
        current_stop_sequence INT,
        current_status STRING COMMENT 'IN_TRANSIT_TO / STOPPED_AT',
        wheelchair_accessible STRING,
        in_service BOOLEAN COMMENT 'hamis, ha nincs járata (pl. üres menet, telephely)',
        first_feed_ts TIMESTAMP COMMENT 'az első snapshot, amelyben ez a jelentés szerepelt',
        ingested_at TIMESTAMP
    ) CLUSTER BY (vehicle_ts)
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SILVER}.trip_updates (
        trip_id STRING,
        trip_start_date DATE COMMENT 'a járat szolgáltatási napja',
        route_id STRING,
        vehicle_id STRING,
        trip_status STRING COMMENT 'SCHEDULED / ADDED / CANCELED',
        stop_sequence INT COMMENT 'törölt járatnál NULL',
        stop_id STRING,
        stop_status STRING COMMENT 'SCHEDULED / SKIPPED / NO_DATA; törölt járatnál NULL',
        is_realtime BOOLEAN COMMENT 'igaz, ha valós idejű előrejelzés (nem NO_DATA, nem törölt)',
        predicted_arrival_ts TIMESTAMP,
        predicted_departure_ts TIMESTAMP,
        scheduled_arrival_ts TIMESTAMP COMMENT 'menetrend szerinti érkezés (silver.stop_times)',
        scheduled_departure_ts TIMESTAMP,
        arrival_delay_sec INT COMMENT 'pozitív = késik, negatív = siet',
        departure_delay_sec INT,
        first_feed_ts TIMESTAMP COMMENT 'az első snapshot, amelyben ez az előrejelzés szerepelt',
        ingested_at TIMESTAMP
    ) CLUSTER BY (trip_start_date, trip_id)
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SILVER}.alerts (
        alert_id STRING,
        cause STRING,
        effect STRING,
        header_hu STRING,
        header_en STRING,
        description_hu STRING,
        description_en STRING,
        url STRING,
        first_seen_ts TIMESTAMP COMMENT 'mikor láttuk először a feedben',
        last_seen_ts TIMESTAMP COMMENT 'mikor láttuk utoljára a feedben',
        active_at_last_seen BOOLEAN COMMENT 'érvényes volt-e a legutóbbi észleléskor',
        updated_at TIMESTAMP
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SILVER}.alert_active_periods (
        alert_id STRING,
        start_ts TIMESTAMP,
        end_ts TIMESTAMP
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {SILVER}.alert_informed_entities (
        alert_id STRING,
        route_id STRING,
        stop_id STRING,
        trip_id STRING,
        trip_start_date DATE
    )
    """,
]
for stmt in DDL:
    spark.sql(stmt)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Feldolgozó logika (foreachBatch + MERGE)

# COMMAND ----------

VP_SCHEMA = (
    "STRUCT<vehicle: STRUCT<current_status: STRING, current_stop_sequence: INT, "
    "position: STRUCT<bearing: DOUBLE, latitude: DOUBLE, longitude: DOUBLE, speed: DOUBLE>, "
    "stop_id: STRING, timestamp: STRING, "
    "trip: STRUCT<route_id: STRING, start_date: STRING, trip_id: STRING>, "
    "vehicle: STRUCT<id: STRING, label: STRING, license_plate: STRING, wheelchair_accessible: STRING>>>"
)
TU_SCHEMA = (
    "STRUCT<trip_update: STRUCT<"
    "stop_time_update: ARRAY<STRUCT<arrival: STRUCT<time: STRING, uncertainty: BIGINT>, "
    "departure: STRUCT<time: STRING, uncertainty: BIGINT>, schedule_relationship: STRING, "
    "stop_id: STRING, stop_sequence: INT>>, "
    "timestamp: STRING, "
    "trip: STRUCT<route_id: STRING, schedule_relationship: STRING, start_date: STRING, trip_id: STRING>, "
    "vehicle: STRUCT<id: STRING>>>"
)
TRANSLATION = "STRUCT<translation: ARRAY<STRUCT<language: STRING, text: STRING>>>"
AL_SCHEMA = (
    "STRUCT<alert: STRUCT<active_period: ARRAY<STRUCT<end: STRING, start: STRING>>, cause: STRING, "
    f"description_text: {TRANSLATION}, effect: STRING, header_text: {TRANSLATION}, "
    "informed_entity: ARRAY<STRUCT<route_id: STRING, stop_id: STRING, "
    "trip: STRUCT<start_date: STRING, trip_id: STRING>>>, "
    f"url: {TRANSLATION}>>"
)


def gtfs_date(col: str) -> str:
    """'20261214' → DATE (hibás értéknél NULL)."""
    return f"to_date(try_to_timestamp({col}, 'yyyyMMdd'))"


def translation(col: str, lang: str) -> str:
    return f"try_element_at(filter({col}.translation, x -> x.language = '{lang}'), 1).text"


VP_MERGE = f"""
MERGE INTO {SILVER}.vehicle_positions t
USING (
    SELECT * FROM (
        SELECT timestamp_seconds(try_cast(v.`timestamp` AS BIGINT)) AS vehicle_ts,
               v.vehicle.id AS vehicle_id,
               v.vehicle.label AS vehicle_label,
               v.vehicle.license_plate AS license_plate,
               v.trip.trip_id AS trip_id,
               v.trip.route_id AS route_id,
               {gtfs_date('v.trip.start_date')} AS trip_start_date,
               v.position.latitude AS lat,
               v.position.longitude AS lon,
               v.position.bearing AS bearing,
               round(v.position.speed * 3.6, 1) AS speed_kmh,
               v.stop_id AS stop_id,
               v.current_stop_sequence AS current_stop_sequence,
               v.current_status AS current_status,
               v.vehicle.wheelchair_accessible AS wheelchair_accessible,
               v.trip.trip_id IS NOT NULL AS in_service,
               feed_timestamp AS first_feed_ts,
               current_timestamp() AS ingested_at
        FROM (SELECT from_json(entity_json, '{VP_SCHEMA}').vehicle AS v, feed_timestamp
              FROM batch WHERE entity_json IS NOT NULL)
    )
    WHERE vehicle_id IS NOT NULL AND vehicle_ts IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY vehicle_id, vehicle_ts ORDER BY first_feed_ts) = 1
) s
ON t.vehicle_ts = s.vehicle_ts AND t.vehicle_id = s.vehicle_id
WHEN NOT MATCHED THEN INSERT *
"""

TU_SOURCE = f"""
CREATE OR REPLACE TEMP VIEW tu_src AS
WITH j AS (
    SELECT feed_timestamp, from_json(entity_json, '{TU_SCHEMA}').trip_update AS tu
    FROM batch
    WHERE entity_id LIKE 'TripUpdate-%' AND entity_json IS NOT NULL
),
s AS (
    SELECT tu.trip.trip_id AS trip_id,
           coalesce({gtfs_date('tu.trip.start_date')},
                    to_date(from_utc_timestamp(feed_timestamp, 'Europe/Budapest'))) AS trip_start_date,
           tu.trip.route_id AS route_id,
           tu.vehicle.id AS vehicle_id,
           coalesce(tu.trip.schedule_relationship, 'SCHEDULED') AS trip_status,
           x.stop_sequence AS stop_sequence,
           x.stop_id AS stop_id,
           -- a szabvány szerint a hiányzó schedule_relationship = SCHEDULED; törölt járatnál nincs megálló
           CASE WHEN x IS NOT NULL THEN coalesce(x.schedule_relationship, 'SCHEDULED') END AS stop_status,
           timestamp_seconds(try_cast(x.arrival.time AS BIGINT)) AS predicted_arrival_ts,
           timestamp_seconds(try_cast(x.departure.time AS BIGINT)) AS predicted_departure_ts,
           feed_timestamp
    FROM j LATERAL VIEW OUTER explode(tu.stop_time_update) e AS x
    WHERE tu.trip.trip_id IS NOT NULL
),
d AS (
    SELECT * FROM s
    QUALIFY row_number() OVER (
        PARTITION BY trip_id, trip_start_date, stop_sequence, trip_status, stop_status,
                     predicted_arrival_ts, predicted_departure_ts
        ORDER BY feed_timestamp) = 1
),
sched AS (
    SELECT d.*,
           -- GTFS idő = a szolgáltatási nap helyi éjfélétől eltelt idő (24:00 fölött is lehet)
           to_utc_timestamp(timestamp_seconds(CAST(unix_date(d.trip_start_date) AS BIGINT) * 86400 + st.arrival_sec),
                            'Europe/Budapest') AS scheduled_arrival_ts,
           to_utc_timestamp(timestamp_seconds(CAST(unix_date(d.trip_start_date) AS BIGINT) * 86400 + st.departure_sec),
                            'Europe/Budapest') AS scheduled_departure_ts
    FROM d
    LEFT JOIN {SILVER}.stop_times st
      ON st.trip_id = d.trip_id AND st.stop_sequence = d.stop_sequence
)
SELECT trip_id, trip_start_date, route_id, vehicle_id, trip_status,
       stop_sequence, stop_id, stop_status,
       coalesce(trip_status <> 'CANCELED' AND stop_status = 'SCHEDULED', false) AS is_realtime,
       predicted_arrival_ts, predicted_departure_ts,
       scheduled_arrival_ts, scheduled_departure_ts,
       CAST(unix_seconds(predicted_arrival_ts) - unix_seconds(scheduled_arrival_ts) AS INT) AS arrival_delay_sec,
       CAST(unix_seconds(predicted_departure_ts) - unix_seconds(scheduled_departure_ts) AS INT) AS departure_delay_sec,
       feed_timestamp AS first_feed_ts,
       current_timestamp() AS ingested_at
FROM sched
"""

TU_MERGE = f"""
MERGE INTO {SILVER}.trip_updates t
USING tu_src s
ON t.trip_start_date = s.trip_start_date
   AND t.trip_id = s.trip_id
   AND t.stop_sequence <=> s.stop_sequence
   AND t.trip_status = s.trip_status
   AND t.stop_status <=> s.stop_status
   AND t.predicted_arrival_ts <=> s.predicted_arrival_ts
   AND t.predicted_departure_ts <=> s.predicted_departure_ts
WHEN NOT MATCHED THEN INSERT *
"""

AL_SOURCE = f"""
CREATE OR REPLACE TEMP VIEW al_src AS
WITH j AS (
    SELECT entity_id AS alert_id, feed_timestamp, from_json(entity_json, '{AL_SCHEMA}').alert AS a
    FROM batch
    WHERE entity_id IS NOT NULL AND entity_json IS NOT NULL
),
latest AS (
    SELECT *,
           min(feed_timestamp) OVER (PARTITION BY alert_id) AS first_seen_ts,
           max(feed_timestamp) OVER (PARTITION BY alert_id) AS last_seen_ts
    FROM j
    QUALIFY row_number() OVER (PARTITION BY alert_id ORDER BY feed_timestamp DESC) = 1
)
SELECT alert_id,
       a.cause AS cause,
       a.effect AS effect,
       {translation('a.header_text', 'hu')} AS header_hu,
       {translation('a.header_text', 'en')} AS header_en,
       {translation('a.description_text', 'hu')} AS description_hu,
       {translation('a.description_text', 'en')} AS description_en,
       coalesce({translation('a.url', 'hu')}, try_element_at(a.url.translation, 1).text) AS url,
       first_seen_ts,
       last_seen_ts,
       coalesce(size(a.active_period), 0) <= 0
         OR exists(a.active_period, p ->
              coalesce(try_cast(p.`start` AS BIGINT), 0) <= unix_seconds(last_seen_ts)
              AND coalesce(try_cast(p.`end` AS BIGINT), 9223372036854775807) >= unix_seconds(last_seen_ts)
            ) AS active_at_last_seen,
       a.active_period AS active_period,
       a.informed_entity AS informed_entity
FROM latest
"""

AL_MERGE = f"""
MERGE INTO {SILVER}.alerts t
USING al_src s
ON t.alert_id = s.alert_id
WHEN MATCHED AND s.last_seen_ts >= t.last_seen_ts THEN UPDATE SET
    cause = s.cause, effect = s.effect,
    header_hu = s.header_hu, header_en = s.header_en,
    description_hu = s.description_hu, description_en = s.description_en, url = s.url,
    first_seen_ts = least(t.first_seen_ts, s.first_seen_ts),
    last_seen_ts = s.last_seen_ts,
    active_at_last_seen = s.active_at_last_seen,
    updated_at = current_timestamp()
WHEN MATCHED THEN UPDATE SET
    first_seen_ts = least(t.first_seen_ts, s.first_seen_ts)
WHEN NOT MATCHED THEN INSERT
    (alert_id, cause, effect, header_hu, header_en, description_hu, description_en, url,
     first_seen_ts, last_seen_ts, active_at_last_seen, updated_at)
VALUES
    (s.alert_id, s.cause, s.effect, s.header_hu, s.header_en, s.description_hu, s.description_en, s.url,
     s.first_seen_ts, s.last_seen_ts, s.active_at_last_seen, current_timestamp())
"""

AL_CHILDREN = [
    f"DELETE FROM {SILVER}.alert_active_periods WHERE alert_id IN (SELECT alert_id FROM al_src)",
    f"""
    INSERT INTO {SILVER}.alert_active_periods
    SELECT alert_id,
           timestamp_seconds(try_cast(p.`start` AS BIGINT)) AS start_ts,
           timestamp_seconds(try_cast(p.`end` AS BIGINT)) AS end_ts
    FROM al_src LATERAL VIEW explode(active_period) e AS p
    """,
    f"DELETE FROM {SILVER}.alert_informed_entities WHERE alert_id IN (SELECT alert_id FROM al_src)",
    f"""
    INSERT INTO {SILVER}.alert_informed_entities
    SELECT alert_id, ie.route_id, ie.stop_id, ie.trip.trip_id,
           {gtfs_date('ie.trip.start_date')} AS trip_start_date
    FROM al_src LATERAL VIEW explode(informed_entity) e AS ie
    """,
]


def _prepare(batch_df):
    session = batch_df.sparkSession
    session.conf.set("spark.sql.session.timeZone", "UTC")
    batch_df.createOrReplaceTempView("batch")
    return session


def process_vehicle_positions(batch_df, batch_id):
    _prepare(batch_df).sql(VP_MERGE)


def process_trip_updates(batch_df, batch_id):
    session = _prepare(batch_df)
    session.sql(TU_SOURCE)
    session.sql(TU_MERGE)


def process_alerts(batch_df, batch_id):
    session = _prepare(batch_df)
    session.sql(AL_SOURCE)
    session.sql(AL_MERGE)
    for stmt in AL_CHILDREN:
        session.sql(stmt)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Futtatás

# COMMAND ----------

STREAMS = [
    ("gtfs_rt_vehicle_positions", "vehicle_positions", process_vehicle_positions),
    ("gtfs_rt_trip_updates", "trip_updates", process_trip_updates),
    ("gtfs_rt_alerts", "alerts", process_alerts),
]

for source_table, name, handler in STREAMS:
    query = (
        spark.readStream.table(f"{BRONZE}.{source_table}")
        .writeStream.foreachBatch(handler)
        .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    print(f"silver.{name} kész")

# COMMAND ----------

import json

summary = spark.sql(f"""
    SELECT 'vehicle_positions' AS tbl, count(*) AS rows FROM {SILVER}.vehicle_positions
    UNION ALL SELECT 'trip_updates', count(*) FROM {SILVER}.trip_updates
    UNION ALL SELECT 'alerts', count(*) FROM {SILVER}.alerts
    UNION ALL SELECT 'alert_active_periods', count(*) FROM {SILVER}.alert_active_periods
    UNION ALL SELECT 'alert_informed_entities', count(*) FROM {SILVER}.alert_informed_entities
""")
display(summary)
dbutils.notebook.exit(json.dumps({r["tbl"]: r["rows"] for r in summary.collect()}))
