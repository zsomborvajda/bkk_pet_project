# Databricks notebook source
# MAGIC %md
# MAGIC # Gold réteg: elemzésre és dashboardra kész táblák
# MAGIC
# MAGIC A silver táblákból számolja újra (felülírással) a gold táblákat. Minden idő **helyi idő**
# MAGIC (Europe/Budapest), kivéve ahol az oszlopnév `_utc`.
# MAGIC
# MAGIC | tábla | egy sor | mire jó |
# MAGIC |---|---|---|
# MAGIC | `gold.dim_route` | viszonylat | név, típus, szín, üzemeltető |
# MAGIC | `gold.dim_stop` | megálló | név, koordináta, szülő állomás |
# MAGIC | `gold.dim_date` | nap | hét napja, hétvége |
# MAGIC | `gold.stop_delays` | járat × megálló × nap, az utolsó előrejelzés alapján | a késésstatisztikák alapja |
# MAGIC | `gold.route_punctuality_hourly` | viszonylat × óra | késési rangsor, napszakos hőtérkép |
# MAGIC | `gold.stop_punctuality_daily` | megálló × nap | térképes késésnézet |
# MAGIC | `gold.vehicles_latest` | jármű, utolsó ismert pozíció | élő térkép |
# MAGIC | `gold.network_snapshot_5min` | 5 perc × járműtípus | a hálózat állapota idősorként |
# MAGIC | `gold.cancellations_daily` | viszonylat × nap | törölt járatok aránya |
# MAGIC | `gold.alerts_enriched` | hír × érintett viszonylat | forgalmi zavarok elemzése |
# MAGIC
# MAGIC **Pontosság definíciója:** pontos, ha az eltérés −1 és +3 perc között van; késik, ha 5 percnél többet.
# MAGIC A 2 óránál nagyobb eltérést forrásadat-hibának tekintjük (`is_outlier`), és kihagyjuk a statisztikákból.

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")
CATALOG = f"bkk_{ENV}"
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.conf.set("spark.sql.session.timeZone", "UTC")

TZ = "Europe/Budapest"
ON_TIME_MIN_SEC, ON_TIME_MAX_SEC = -60, 180
LATE_SEC = 300
OUTLIER_SEC = 7200

# a statisztikákba csak a valós idejű, már elhaladt, nem kiugró megállóesemények számítanak
VALID_EVENT = "is_realtime AND is_passed AND NOT is_outlier AND delay_sec IS NOT NULL"
ON_TIME_PCT = f"round(100 * avg(CASE WHEN delay_sec BETWEEN {ON_TIME_MIN_SEC} AND {ON_TIME_MAX_SEC} THEN 1 ELSE 0 END), 1)"
LATE_PCT = f"round(100 * avg(CASE WHEN delay_sec > {LATE_SEC} THEN 1 ELSE 0 END), 1)"


def local(col: str) -> str:
    return f"from_utc_timestamp({col}, '{TZ}')"


print(f"env={ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimenziók

# COMMAND ----------

DIMENSIONS = {
    "dim_route": """
        CREATE OR REPLACE TABLE gold.dim_route AS
        SELECT r.route_id, r.route_short_name, r.route_long_name, r.route_desc,
               r.route_type, r.route_type_name, r.route_color, r.route_text_color, r.route_sort_order,
               r.agency_id, a.agency_name
        FROM silver.routes r
        LEFT JOIN silver.agency a USING (agency_id)
    """,
    "dim_stop": """
        CREATE OR REPLACE TABLE gold.dim_stop AS
        SELECT s.stop_id, s.stop_name, s.stop_code, s.stop_lat, s.stop_lon, s.location_type,
               s.parent_station, p.stop_name AS parent_station_name, s.wheelchair_boarding
        FROM silver.stops s
        LEFT JOIN silver.stops p ON p.stop_id = s.parent_station
    """,
    "dim_date": """
        CREATE OR REPLACE TABLE gold.dim_date AS
        WITH bounds AS (
            SELECT least((SELECT min(feed_start_date) FROM silver.feed_info),
                         (SELECT min(trip_start_date) FROM silver.trip_updates),
                         current_date()) AS d0,
                   greatest((SELECT max(feed_end_date) FROM silver.feed_info), current_date()) AS d1
        )
        SELECT d AS date, year(d) AS year, month(d) AS month, day(d) AS day,
               weekday(d) + 1 AS day_of_week,
               element_at(array('hétfő', 'kedd', 'szerda', 'csütörtök', 'péntek', 'szombat', 'vasárnap'),
                          weekday(d) + 1) AS day_name_hu,
               weekday(d) >= 5 AS is_weekend
        FROM bounds LATERAL VIEW explode(sequence(d0, d1, INTERVAL 1 DAY)) e AS d
    """,
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pontosság

# COMMAND ----------

PUNCTUALITY = {
    "stop_delays": f"""
        CREATE OR REPLACE TABLE gold.stop_delays CLUSTER BY (service_date, route_id) AS
        WITH last_pred AS (
            SELECT * FROM silver.trip_updates
            WHERE stop_sequence IS NOT NULL AND trip_status <> 'CANCELED'
            QUALIFY row_number() OVER (
                PARTITION BY trip_id, trip_start_date, stop_sequence ORDER BY first_feed_ts DESC) = 1
        ),
        latest_feed AS (SELECT max(first_feed_ts) AS max_feed_ts FROM silver.trip_updates),
        base AS (
            SELECT p.*,
                   coalesce(p.scheduled_arrival_ts, p.scheduled_departure_ts) AS sched_ts,
                   coalesce(p.predicted_arrival_ts, p.predicted_departure_ts) AS final_ts,
                   coalesce(p.arrival_delay_sec, p.departure_delay_sec) AS delay,
                   l.max_feed_ts
            FROM last_pred p CROSS JOIN latest_feed l
        )
        SELECT b.trip_start_date AS service_date,
               hour({local('b.sched_ts')}) AS hour_local,
               b.route_id, r.route_short_name, r.route_type_name, r.route_color,
               b.trip_id, t.direction_id, t.trip_headsign, b.trip_status, b.vehicle_id,
               b.stop_sequence, b.stop_id, s.stop_name,
               {local('b.sched_ts')} AS scheduled_arrival_local,
               {local('b.final_ts')} AS final_arrival_local,
               b.delay AS delay_sec,
               CASE
                   WHEN b.delay IS NULL THEN 'nincs adat'
                   WHEN b.delay < {ON_TIME_MIN_SEC} THEN 'siet (1 percnél több)'
                   WHEN b.delay <= {ON_TIME_MAX_SEC} THEN 'pontos'
                   WHEN b.delay <= {LATE_SEC} THEN 'késik (3–5 perc)'
                   ELSE 'késik (5 percnél több)'
               END AS delay_category,
               b.is_realtime,
               coalesce(b.final_ts <= b.max_feed_ts, false) AS is_passed,
               coalesce(abs(b.delay) > {OUTLIER_SEC}, false) AS is_outlier,
               b.first_feed_ts AS last_prediction_utc
        FROM base b
        LEFT JOIN gold.dim_route r ON r.route_id = b.route_id
        LEFT JOIN silver.trips t ON t.trip_id = b.trip_id
        LEFT JOIN silver.stops s ON s.stop_id = b.stop_id
    """,
    "route_punctuality_hourly": f"""
        CREATE OR REPLACE TABLE gold.route_punctuality_hourly AS
        WITH obs AS (
            SELECT service_date, hour_local, route_id,
                   count(*) AS stop_events,
                   count(DISTINCT trip_id) AS trips,
                   round(avg(delay_sec)) AS avg_delay_sec,
                   percentile_approx(delay_sec, 0.5) AS p50_delay_sec,
                   percentile_approx(delay_sec, 0.95) AS p95_delay_sec,
                   {ON_TIME_PCT} AS on_time_pct,
                   {LATE_PCT} AS late_5min_pct
            FROM gold.stop_delays
            WHERE {VALID_EVENT}
            GROUP BY ALL
        ),
        cancelled AS (
            SELECT DISTINCT trip_start_date AS service_date, trip_id, route_id
            FROM silver.trip_updates WHERE trip_status = 'CANCELED'
        ),
        first_dep AS (
            SELECT st.trip_id, min(st.departure_sec) AS first_dep_sec
            FROM silver.stop_times st LEFT SEMI JOIN cancelled c ON c.trip_id = st.trip_id
            GROUP BY st.trip_id
        ),
        canc AS (
            SELECT c.service_date, CAST(floor(f.first_dep_sec / 3600) % 24 AS INT) AS hour_local, c.route_id,
                   count(*) AS cancelled_trips
            FROM cancelled c LEFT JOIN first_dep f USING (trip_id)
            GROUP BY ALL
        )
        SELECT service_date, hour_local, route_id, r.route_short_name, r.route_type_name, r.route_color,
               coalesce(o.stop_events, 0) AS stop_events,
               coalesce(o.trips, 0) AS trips,
               o.avg_delay_sec, o.p50_delay_sec, o.p95_delay_sec, o.on_time_pct, o.late_5min_pct,
               coalesce(c.cancelled_trips, 0) AS cancelled_trips
        FROM obs o
        FULL OUTER JOIN canc c USING (service_date, hour_local, route_id)
        LEFT JOIN gold.dim_route r USING (route_id)
    """,
    "stop_punctuality_daily": f"""
        CREATE OR REPLACE TABLE gold.stop_punctuality_daily AS
        SELECT d.service_date, d.stop_id, s.stop_name, s.stop_lat, s.stop_lon,
               count(*) AS stop_events,
               count(DISTINCT d.route_id) AS routes,
               round(avg(d.delay_sec)) AS avg_delay_sec,
               percentile_approx(d.delay_sec, 0.95) AS p95_delay_sec,
               {ON_TIME_PCT} AS on_time_pct,
               {LATE_PCT} AS late_5min_pct
        FROM gold.stop_delays d
        LEFT JOIN gold.dim_stop s USING (stop_id)
        WHERE {VALID_EVENT}
        GROUP BY ALL
    """,
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Élő helyzet, kimaradások, zavarok

# COMMAND ----------

OPERATIONS = {
    "vehicles_latest": f"""
        CREATE OR REPLACE TABLE gold.vehicles_latest AS
        WITH v AS (
            SELECT * FROM silver.vehicle_positions
            QUALIFY row_number() OVER (PARTITION BY vehicle_id ORDER BY vehicle_ts DESC) = 1
        ),
        mx AS (SELECT max(vehicle_ts) AS max_ts FROM silver.vehicle_positions)
        SELECT v.vehicle_id, v.license_plate, v.in_service,
               v.route_id, r.route_short_name, r.route_type_name, r.route_color,
               v.trip_id, t.trip_headsign, v.vehicle_label,
               v.stop_id AS next_stop_id, s.stop_name AS next_stop_name, v.current_status,
               v.lat, v.lon, v.bearing, v.speed_kmh,
               d.delay_sec AS current_delay_sec,
               {local('v.vehicle_ts')} AS last_seen_local,
               v.vehicle_ts < mx.max_ts - INTERVAL 10 MINUTES AS is_stale
        FROM v CROSS JOIN mx
        LEFT JOIN gold.dim_route r ON r.route_id = v.route_id
        LEFT JOIN silver.trips t ON t.trip_id = v.trip_id
        LEFT JOIN silver.stops s ON s.stop_id = v.stop_id
        LEFT JOIN gold.stop_delays d
          ON d.trip_id = v.trip_id AND d.service_date = v.trip_start_date
         AND d.stop_sequence = v.current_stop_sequence
    """,
    "network_snapshot_5min": f"""
        CREATE OR REPLACE TABLE gold.network_snapshot_5min AS
        WITH veh AS (
            SELECT timestamp_seconds(floor(unix_seconds(v.vehicle_ts) / 300) * 300) AS bucket_utc,
                   coalesce(r.route_type_name, 'ismeretlen') AS route_type_name,
                   count(DISTINCT v.vehicle_id) AS vehicles_in_service
            FROM silver.vehicle_positions v
            LEFT JOIN gold.dim_route r USING (route_id)
            WHERE v.in_service
            GROUP BY ALL
        ),
        arr AS (
            SELECT timestamp_seconds(floor(unix_seconds(to_utc_timestamp(final_arrival_local, '{TZ}')) / 300) * 300) AS bucket_utc,
                   coalesce(route_type_name, 'ismeretlen') AS route_type_name,
                   count(*) AS arrivals,
                   round(avg(delay_sec)) AS avg_delay_sec,
                   {LATE_PCT} AS late_5min_pct
            FROM gold.stop_delays
            WHERE {VALID_EVENT}
            GROUP BY ALL
        )
        SELECT {local('bucket_utc')} AS ts_local, bucket_utc, route_type_name,
               coalesce(veh.vehicles_in_service, 0) AS vehicles_in_service,
               coalesce(arr.arrivals, 0) AS arrivals,
               arr.avg_delay_sec, arr.late_5min_pct
        FROM veh FULL OUTER JOIN arr USING (bucket_utc, route_type_name)
    """,
    "cancellations_daily": """
        CREATE OR REPLACE TABLE gold.cancellations_daily AS
        WITH obs AS (
            SELECT trip_start_date AS service_date, route_id,
                   count(DISTINCT trip_id) AS observed_trips,
                   count(DISTINCT CASE WHEN trip_status = 'CANCELED' THEN trip_id END) AS cancelled_trips
            FROM silver.trip_updates
            GROUP BY ALL
        ),
        sched AS (
            SELECT cd.service_date, t.route_id, count(*) AS scheduled_trips
            FROM silver.trips t
            JOIN silver.calendar_dates cd ON cd.service_id = t.service_id AND cd.exception_type = 1
            WHERE cd.service_date IN (SELECT DISTINCT service_date FROM obs)
            GROUP BY ALL
        )
        SELECT service_date, route_id, r.route_short_name, r.route_type_name,
               s.scheduled_trips,
               coalesce(o.observed_trips, 0) AS observed_trips,
               coalesce(o.cancelled_trips, 0) AS cancelled_trips,
               round(100 * coalesce(o.cancelled_trips, 0) / s.scheduled_trips, 2) AS cancel_pct
        FROM sched s
        FULL OUTER JOIN obs o USING (service_date, route_id)
        LEFT JOIN gold.dim_route r USING (route_id)
    """,
    "alerts_enriched": f"""
        CREATE OR REPLACE TABLE gold.alerts_enriched AS
        WITH periods AS (
            SELECT alert_id,
                   min(start_ts) AS first_start_ts,
                   max(end_ts) AS last_end_ts,
                   count(*) AS periods,
                   max(CASE WHEN coalesce(start_ts, TIMESTAMP'1970-01-01') <= current_timestamp()
                             AND coalesce(end_ts, TIMESTAMP'9999-12-31') >= current_timestamp()
                            THEN 1 ELSE 0 END) = 1 AS active_now
            FROM silver.alert_active_periods
            GROUP BY alert_id
        ),
        routes AS (
            SELECT DISTINCT alert_id, route_id FROM silver.alert_informed_entities WHERE route_id IS NOT NULL
        ),
        latest AS (SELECT max(last_seen_ts) AS max_seen FROM silver.alerts)
        SELECT a.alert_id, ar.route_id, r.route_short_name, r.route_type_name,
               a.cause, a.effect, a.header_hu, a.description_hu, a.header_en, a.url,
               {local('p.first_start_ts')} AS start_local,
               {local('p.last_end_ts')} AS end_local,
               round((unix_seconds(p.last_end_ts) - unix_seconds(p.first_start_ts)) / 60) AS duration_min,
               p.periods,
               a.last_seen_ts >= l.max_seen AS in_latest_feed,
               a.last_seen_ts >= l.max_seen AND coalesce(p.active_now, true) AS is_active_now,
               {local('a.first_seen_ts')} AS first_seen_local,
               {local('a.last_seen_ts')} AS last_seen_local
        FROM silver.alerts a
        CROSS JOIN latest l
        LEFT JOIN routes ar USING (alert_id)
        LEFT JOIN periods p USING (alert_id)
        LEFT JOIN gold.dim_route r ON r.route_id = ar.route_id
    """,
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Futtatás (függőségi sorrendben)

# COMMAND ----------

import json

counts = {}
for group in (DIMENSIONS, PUNCTUALITY, OPERATIONS):
    for name, stmt in group.items():
        spark.sql(stmt)
        counts[name] = spark.table(f"gold.{name}").count()
        print(f"gold.{name}: {counts[name]} sor")

dbutils.notebook.exit(json.dumps(counts))
