# Databricks notebook source
# MAGIC %md
# MAGIC # BKK silver: járműkövetés (hol tart most a jármű, és mi a teljes útvonala)
# MAGIC
# MAGIC A `bkk_opendata_ingest` által írt bronze táblákból (GTFS statikus + GTFS-realtime) két silver táblát épít:
# MAGIC
# MAGIC | Tábla | Szemcsézettség | Tartalom |
# MAGIC |---|---|---|
# MAGIC | `silver.vehicle_position_current` | 1 sor / jármű | A legfrissebb pozíció: melyik viszonylat melyik menetén van, utolsó és következő megálló, megtett távolság az útvonalon (m, %), aktuális késés, várható érkezés a végállomásra. |
# MAGIC | `silver.vehicle_trip_stops` | 1 sor / jármű × megálló | Minden úton lévő jármű aktuális menetének teljes megállólistája: menetrendi és valós idejű (tényleges / előrejelzett) időpontok, késés, státusz (`PASSED` / `AT_STOP` / `NEXT` / `UPCOMING` / `SKIPPED`). |
# MAGIC
# MAGIC **Pillanatkép:** a VehiclePositions feed legutolsó lekérése (`snapshot_ts`), és a hozzá időben legközelebbi (legfeljebb 2 perccel későbbi) TripUpdates lekérés. A táblák minden futáskor teljesen újraíródnak (`CREATE OR REPLACE`), a korábbi állapotok a Delta history-ból (time travel) érhetők el.
# MAGIC
# MAGIC **Takarítás:**
# MAGIC - Csak a pillanatkép rekordjai, törölt (`is_deleted`) entity nélkül, járművenként egy sor (a legfrissebb `timestamp`).
# MAGIC - Üres stringek → `NULL`; Budapest-környéki befoglaló téglalapon kívüli koordináta, 0–360°-on kívüli irány, irreálisan nagy sebesség → `NULL`.
# MAGIC - A `max_position_age_min`-nél régebbi pozíciók kimaradnak (a jármű vélhetően már nem ad jelet).
# MAGIC - Epoch → `timestamp`, m/s → km/h, GTFS idő (`25:10:00`) → valódi időpont a menet szolgálati napja alapján (Europe/Budapest, DST-helyes: „déli 12 óra − 12 h” szabály).
# MAGIC - A TripUpdates `NO_DATA` megállóinál a feed csak a menetrendet ismétli → ott nincs valós idejű idő (`NULL`), hogy ne tűnjön pontosnak.
# MAGIC - Az irány (`direction_id`) a statikus `trips` táblából jön, mert a realtime feedben nincs kitöltve.
# MAGIC - Statikus menetrendben nem szereplő (`ADDED`) meneteknél a megállólista a TripUpdates-ből jön (menetrendi idő nélkül).
# MAGIC
# MAGIC **Pozíció az útvonalon:** a jármű koordinátáját a menet shape-jének (útvonal-geometria) legközelebbi pontjára vetítjük, az utolsó és a következő megálló közötti szakaszon belül keresve (így az oda-vissza / hurkos útvonalaknál sem ugrik rossz ágra). A `shape_dist_traveled` méterben van, ebből jön a megtett távolság, a hátralévő táv a következő megállóig és a `progress_pct`. Shape nélküli menetnél a megállószám alapján számol (`progress_method`).

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
dbutils.widgets.text("max_position_age_min", "10")
dbutils.widgets.text("snapshot_ts", "")  # üres = legutolsó; különben budapesti idő, pl. 2026-12-14 14:20:00


ENV = dbutils.widgets.get("env")
MAX_POSITION_AGE_MIN = int(dbutils.widgets.get("max_position_age_min"))
SNAPSHOT_TS = dbutils.widgets.get("snapshot_ts").strip()

CATALOG = f"bkk_{ENV}"
B = f"`{CATALOG}`.`bronze`"
S = f"`{CATALOG}`.`silver`"

LOCAL_TZ = "Europe/Budapest"
# Budapest környéki befoglaló téglalap (lat_min, lat_max, lon_min, lon_max) - ugyanaz, mint a DQ notebookban
BBOX = (47.0, 47.8, 18.6, 19.6)
MAX_SPEED_MS = 40          # 144 km/h fölött hibás mérésnek tekintjük
TU_MAX_LAG_SEC = 120       # TripUpdates pillanatkép legfeljebb ennyivel lehet a VP pillanatkép után
SHAPE_SEARCH_MARGIN_M = 150  # a vetítésnél ennyivel tágítjuk az utolsó/következő megálló közötti szakaszt
OFF_ROUTE_M = 300          # ennél messzebb a shape-től: is_off_route = true

# Csak megjelenítésre: az időbélyegek budapesti időben látszanak. A számítások ettől függetlenek.
spark.conf.set("spark.sql.session.timeZone", LOCAL_TZ)

# A pillanatképek időpontját egyszer rögzítjük (epoch mp), így a két tábla ugyanabból az állapotból készül
# akkor is, ha közben az ingest új adatot ír.
_snap_filter = f"WHERE feed_ts <= to_timestamp('{SNAPSHOT_TS}')" if SNAPSHOT_TS else ""
VP_EPOCH = spark.sql(f"SELECT unix_seconds(max(feed_ts)) AS e FROM {B}.gtfs_rt_vehicle_positions {_snap_filter}").first().e
if VP_EPOCH is None:
    raise ValueError(f"Nincs VehiclePositions adat a {B}.gtfs_rt_vehicle_positions táblában (snapshot_ts='{SNAPSHOT_TS}')")
TU_EPOCH = spark.sql(f"""
SELECT coalesce(max(CASE WHEN unix_seconds(feed_ts) <= {VP_EPOCH} + {TU_MAX_LAG_SEC} THEN unix_seconds(feed_ts) END),
                max(unix_seconds(feed_ts))) AS e
FROM {B}.gtfs_rt_trip_updates
""").first().e
if TU_EPOCH is None:
    print("⚠️ Nincs TripUpdates adat: a valós idejű idők és a késés üresek lesznek.")
    TU_EPOCH = -1

print(f"env={ENV} catalog={CATALOG} max_position_age_min={MAX_POSITION_AGE_MIN}")
print(f"VP pillanatkép: {VP_EPOCH} | TU pillanatkép: {TU_EPOCH} (eltérés: {None if TU_EPOCH is None else TU_EPOCH - VP_EPOCH} s)")

# COMMAND ----------

lat_min, lat_max, lon_min, lon_max = BBOX


def gtfs_secs(col):
    """GTFS idő (H:MM:SS, 24 óra fölé is mehet) -> másodperc a szolgálati nap kezdetétől."""
    return (f"(try_cast(split({col}, ':')[0] AS INT) * 3600 + try_cast(split({col}, ':')[1] AS INT) * 60"
            f" + try_cast(split({col}, ':')[2] AS INT))")


def service_day_epoch(yyyymmdd):
    """A GTFS szolgálati nap kezdete epoch másodpercben: helyi idő szerinti dél - 12 óra (DST-napokon is helyes)."""
    return (f"(unix_seconds(make_timestamp(int(substr({yyyymmdd}, 1, 4)), int(substr({yyyymmdd}, 5, 2)),"
            f" int(substr({yyyymmdd}, 7, 2)), 12, 0, 0, '{LOCAL_TZ}')) - 43200)")


def haversine_m(lat1, lon1, lat2, lon2):
    return (f"(2 * 6371000 * asin(sqrt(pow(sin(radians({lat2} - {lat1}) / 2), 2)"
            f" + cos(radians({lat1})) * cos(radians({lat2})) * pow(sin(radians({lon2} - {lon1}) / 2), 2))))")


ROUTE_TYPE_NAME = """CASE route_type
    WHEN 0 THEN 'tram' WHEN 1 THEN 'subway' WHEN 2 THEN 'rail' WHEN 3 THEN 'bus' WHEN 4 THEN 'ferry'
    WHEN 7 THEN 'funicular' WHEN 11 THEN 'trolleybus' WHEN 109 THEN 'suburban_rail'
    WHEN 700 THEN 'bus' WHEN 800 THEN 'trolleybus' WHEN 900 THEN 'tram' WHEN 1000 THEN 'ferry'
    ELSE 'other' END"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Köztes nézetek
# MAGIC Sorrendben épülnek egymásra (temp view-k); a két végső tábla ezekből készül.

# COMMAND ----------

VIEWS = []

# 1.1 Legfrissebb VehiclePositions pillanatkép, takarítva, járművenként 1 sor
VIEWS.append(("vp_latest", f"""
WITH raw AS (
  SELECT f.feed_ts AS snapshot_ts, f.entity.vehicle AS v
  FROM {B}.gtfs_rt_vehicle_positions f
  WHERE f.feed_ts = timestamp_seconds({VP_EPOCH}) AND f.entity.vehicle IS NOT NULL AND NOT coalesce(f.entity.is_deleted, false)
),
clean AS (
  SELECT
    snapshot_ts,
    nullif(trim(v.vehicle.id), '')                       AS vehicle_id,
    nullif(trim(v.vehicle.license_plate), '')            AS license_plate,
    nullif(trim(v.vehicle.label), '')                    AS vehicle_label,
    v.vehicle.wheelchair_accessible                      AS wheelchair_accessible,
    nullif(trim(v.trip.trip_id), '')                     AS trip_id,
    nullif(trim(v.trip.route_id), '')                    AS rt_route_id,
    nullif(trim(v.trip.start_date), '')                  AS trip_start_date_str,
    v.trip.schedule_relationship                         AS trip_schedule_relationship,
    v.position.latitude                                  AS raw_lat,
    v.position.longitude                                 AS raw_lon,
    v.position.bearing                                   AS raw_bearing,
    v.position.speed                                     AS raw_speed,
    v.current_status                                     AS current_status,
    v.current_stop_sequence                              AS current_stop_sequence,
    nullif(trim(v.stop_id), '')                          AS rt_stop_id,
    timestamp_seconds(v.timestamp)                       AS position_ts
  FROM raw
)
SELECT
  snapshot_ts, vehicle_id, license_plate, vehicle_label, wheelchair_accessible,
  trip_id, rt_route_id, trip_start_date_str,
  to_date(trip_start_date_str, 'yyyyMMdd')               AS trip_start_date,
  trip_schedule_relationship,
  (raw_lat BETWEEN {lat_min} AND {lat_max} AND raw_lon BETWEEN {lon_min} AND {lon_max}) AS is_position_valid,
  CASE WHEN raw_lat BETWEEN {lat_min} AND {lat_max} AND raw_lon BETWEEN {lon_min} AND {lon_max} THEN raw_lat END AS latitude,
  CASE WHEN raw_lat BETWEEN {lat_min} AND {lat_max} AND raw_lon BETWEEN {lon_min} AND {lon_max} THEN raw_lon END AS longitude,
  CASE WHEN raw_bearing >= 0 AND raw_bearing <= 360 THEN raw_bearing END AS bearing,
  CASE WHEN raw_speed >= 0 AND raw_speed <= {MAX_SPEED_MS} THEN round(raw_speed * 3.6, 1) END AS speed_kmh,
  current_status,
  CASE WHEN trip_id IS NOT NULL THEN current_stop_sequence END AS current_stop_sequence,
  rt_stop_id,
  position_ts,
  unix_seconds(snapshot_ts) - unix_seconds(position_ts) AS position_age_sec
FROM clean
WHERE vehicle_id IS NOT NULL
  AND position_ts >= snapshot_ts - INTERVAL {MAX_POSITION_AGE_MIN} MINUTES
QUALIFY row_number() OVER (PARTITION BY vehicle_id ORDER BY position_ts DESC, trip_id NULLS LAST) = 1
"""))

# 1.2 TripUpdates: a VP pillanatképhez legközelebbi lekérés, csak az úton lévő járművek menetei, megállónként
VIEWS.append(("tu_stop_updates", f"""
WITH trips AS (
  SELECT t.feed_ts AS tu_snapshot_ts,
         t.entity.trip_update.trip.trip_id    AS trip_id,
         t.entity.trip_update.trip.start_date AS trip_start_date_str,
         t.entity.trip_update.stop_time_update AS stus
  FROM {B}.gtfs_rt_trip_updates t
  WHERE t.feed_ts = timestamp_seconds({TU_EPOCH}) AND t.entity.trip_update IS NOT NULL AND NOT coalesce(t.entity.is_deleted, false)
    AND t.entity.trip_update.trip.trip_id IN (SELECT trip_id FROM vp_latest WHERE trip_id IS NOT NULL)
),
exploded AS (
  SELECT tu_snapshot_ts, trip_id, trip_start_date_str, explode(stus) AS u FROM trips
)
SELECT
  tu_snapshot_ts, trip_id, trip_start_date_str,
  u.stop_sequence                        AS stop_sequence,
  nullif(trim(u.stop_id), '')            AS stop_id,
  u.schedule_relationship                AS rt_stop_relationship,
  timestamp_seconds(u.arrival.time)      AS tu_arrival_ts,
  timestamp_seconds(u.departure.time)    AS tu_departure_ts
FROM exploded
WHERE u.stop_sequence IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY trip_id, trip_start_date_str, stop_sequence ORDER BY tu_snapshot_ts DESC) = 1
"""))

# 1.3 Az úton lévő járművek meneteinek megállói: statikus menetrend, ADDED menetnél a TripUpdates megállólistája
VIEWS.append(("trip_stops_base", f"""
WITH active AS (
  SELECT DISTINCT trip_id, trip_start_date_str FROM vp_latest WHERE trip_id IS NOT NULL
),
static_stops AS (
  SELECT a.trip_id, a.trip_start_date_str,
         try_cast(st.stop_sequence AS INT)          AS stop_sequence,
         st.stop_id,
         nullif(st.stop_headsign, '')               AS stop_headsign,
         try_cast(st.shape_dist_traveled AS DOUBLE) AS shape_dist_traveled_m,
         {gtfs_secs('st.arrival_time')}             AS arr_secs,
         {gtfs_secs('st.departure_time')}           AS dep_secs,
         try_cast(st.pickup_type AS INT)            AS pickup_type,
         try_cast(st.drop_off_type AS INT)          AS drop_off_type,
         true                                       AS is_static_trip
  FROM {B}.gtfs_stop_times st JOIN active a ON st.trip_id = a.trip_id
),
rt_only_stops AS (
  SELECT tu.trip_id, tu.trip_start_date_str, tu.stop_sequence, tu.stop_id,
         CAST(NULL AS STRING) AS stop_headsign, CAST(NULL AS DOUBLE) AS shape_dist_traveled_m,
         CAST(NULL AS INT) AS arr_secs, CAST(NULL AS INT) AS dep_secs,
         CAST(NULL AS INT) AS pickup_type, CAST(NULL AS INT) AS drop_off_type,
         false AS is_static_trip
  FROM tu_stop_updates tu
  WHERE tu.trip_id NOT IN (SELECT trip_id FROM static_stops)
)
SELECT s.*,
  CASE WHEN s.arr_secs IS NOT NULL THEN timestamp_seconds({service_day_epoch('s.trip_start_date_str')} + s.arr_secs) END AS scheduled_arrival_ts,
  CASE WHEN s.dep_secs IS NOT NULL THEN timestamp_seconds({service_day_epoch('s.trip_start_date_str')} + s.dep_secs) END AS scheduled_departure_ts
FROM (SELECT * FROM static_stops UNION ALL SELECT * FROM rt_only_stops) s
"""))

# 1.4 Menet- és viszonylat-attribútumok (statikus trips + routes; ADDED menetnél a realtime route_id)
VIEWS.append(("vehicle_trip", f"""
SELECT
  v.vehicle_id, v.trip_id,
  coalesce(t.route_id, v.rt_route_id)                AS route_id,
  r.route_short_name,
  r.route_desc,
  try_cast(r.route_type AS INT)                      AS route_type,
  concat('#', nullif(r.route_color, ''))             AS route_color,
  try_cast(t.direction_id AS INT)                    AS direction_id,
  nullif(t.trip_headsign, '')                        AS trip_headsign,
  nullif(t.shape_id, '')                             AS shape_id
FROM vp_latest v
LEFT JOIN {B}.gtfs_trips t ON t.trip_id = v.trip_id
LEFT JOIN {B}.gtfs_routes r ON r.route_id = coalesce(t.route_id, v.rt_route_id)
WHERE v.trip_id IS NOT NULL
"""))

# 1.5 Jármű × megálló: statikus + realtime idők, státusz
VIEWS.append(("vehicle_stops", f"""
WITH j AS (
  SELECT
    v.snapshot_ts, tu.tu_snapshot_ts, v.vehicle_id, v.license_plate, v.trip_id, v.trip_start_date,
    v.current_status, v.current_stop_sequence,
    s.stop_sequence, s.stop_id, s.stop_headsign, s.shape_dist_traveled_m,
    s.scheduled_arrival_ts, s.scheduled_departure_ts, s.pickup_type, s.drop_off_type, s.is_static_trip,
    tu.rt_stop_relationship,
    CASE WHEN tu.rt_stop_relationship = 'SCHEDULED' THEN tu.tu_arrival_ts END   AS rt_arrival_ts,
    CASE WHEN tu.rt_stop_relationship = 'SCHEDULED' THEN tu.tu_departure_ts END AS rt_departure_ts
  FROM vp_latest v
  JOIN trip_stops_base s ON s.trip_id = v.trip_id AND s.trip_start_date_str <=> v.trip_start_date_str
  LEFT JOIN tu_stop_updates tu
    ON tu.trip_id = s.trip_id AND tu.trip_start_date_str <=> s.trip_start_date_str AND tu.stop_sequence = s.stop_sequence
),
w AS (
  SELECT j.*,
    row_number() OVER (PARTITION BY vehicle_id ORDER BY stop_sequence) AS stop_order,
    count(*)     OVER (PARTITION BY vehicle_id)                        AS stops_total,
    min(CASE WHEN stop_sequence > current_stop_sequence THEN stop_sequence END) OVER (PARTITION BY vehicle_id) AS seq_after_current
  FROM j
)
SELECT w.*,
  CASE
    WHEN current_stop_sequence IS NULL                                   THEN 'UNKNOWN'
    WHEN stop_sequence < current_stop_sequence                           THEN 'PASSED'
    WHEN rt_stop_relationship = 'SKIPPED'                                THEN 'SKIPPED'
    WHEN stop_sequence = current_stop_sequence AND current_status = 'STOPPED_AT' THEN 'AT_STOP'
    WHEN stop_sequence = CASE WHEN current_status = 'STOPPED_AT' THEN seq_after_current ELSE current_stop_sequence END THEN 'NEXT'
    ELSE 'UPCOMING'
  END AS stop_status,
  unix_seconds(rt_arrival_ts)   - unix_seconds(scheduled_arrival_ts)   AS arrival_delay_sec,
  unix_seconds(rt_departure_ts) - unix_seconds(scheduled_departure_ts) AS departure_delay_sec
FROM w
"""))

# 1.6 Pozíció vetítése a shape-re az utolsó (elhagyott / aktuális) és a következő megálló közötti szakaszon
VIEWS.append(("vehicle_shape_position", f"""
WITH seg AS (
  SELECT vehicle_id,
    max(CASE WHEN stop_status IN ('PASSED', 'AT_STOP') THEN shape_dist_traveled_m END) AS from_m,
    min(CASE WHEN stop_status IN ('AT_STOP', 'NEXT')   THEN shape_dist_traveled_m END) AS to_m,
    min(shape_dist_traveled_m) AS first_stop_m,
    max(shape_dist_traveled_m) AS last_stop_m
  FROM vehicle_stops GROUP BY vehicle_id
),
veh AS (
  SELECT v.vehicle_id, v.latitude, v.longitude, vt.shape_id, seg.first_stop_m, seg.last_stop_m,
         coalesce(seg.from_m, seg.first_stop_m) - {SHAPE_SEARCH_MARGIN_M} AS lo_m,
         coalesce(seg.to_m, seg.last_stop_m)     + {SHAPE_SEARCH_MARGIN_M} AS hi_m
  FROM vp_latest v
  JOIN vehicle_trip vt ON vt.vehicle_id = v.vehicle_id
  JOIN seg ON seg.vehicle_id = v.vehicle_id
  WHERE v.latitude IS NOT NULL AND vt.shape_id IS NOT NULL
),
pts AS (
  SELECT shape_id,
         try_cast(shape_pt_lat AS DOUBLE)        AS lat,
         try_cast(shape_pt_lon AS DOUBLE)        AS lon,
         try_cast(shape_dist_traveled AS DOUBLE) AS d
  FROM {B}.gtfs_shapes WHERE shape_id IN (SELECT shape_id FROM veh)
)
SELECT veh.vehicle_id, veh.first_stop_m, veh.last_stop_m,
       p.d AS dist_along_shape_m,
       round({haversine_m('veh.latitude', 'veh.longitude', 'p.lat', 'p.lon')}, 1) AS shape_match_dist_m
FROM veh JOIN pts p ON p.shape_id = veh.shape_id AND p.d BETWEEN veh.lo_m AND veh.hi_m
QUALIFY row_number() OVER (PARTITION BY veh.vehicle_id
                           ORDER BY {haversine_m('veh.latitude', 'veh.longitude', 'p.lat', 'p.lon')}, p.d) = 1
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Végső táblák lekérdezései

# COMMAND ----------

SQL_TRIP_STOPS = f"""
SELECT
  vs.snapshot_ts,
  vs.tu_snapshot_ts,
  vs.vehicle_id,
  vs.license_plate,
  vs.trip_id,
  vs.trip_start_date,
  vt.route_id,
  vt.route_short_name,
  {ROUTE_TYPE_NAME.replace('route_type', 'vt.route_type')} AS route_type_name,
  vt.direction_id,
  vt.trip_headsign,
  vt.shape_id,
  vs.stop_sequence,
  vs.stop_order,
  vs.stops_total,
  vs.stop_id,
  st.stop_name,
  try_cast(st.stop_lat AS DOUBLE)       AS stop_lat,
  try_cast(st.stop_lon AS DOUBLE)       AS stop_lon,
  nullif(st.parent_station, '')         AS parent_station,
  try_cast(st.wheelchair_boarding AS INT) AS wheelchair_boarding,
  vs.stop_headsign,
  vs.shape_dist_traveled_m,
  vs.pickup_type,
  vs.drop_off_type,
  vs.scheduled_arrival_ts,
  vs.scheduled_departure_ts,
  vs.rt_arrival_ts,
  vs.rt_departure_ts,
  CASE WHEN vs.rt_arrival_ts IS NULL AND vs.rt_departure_ts IS NULL THEN NULL
       WHEN vs.stop_status IN ('PASSED', 'AT_STOP') THEN 'ACTUAL' ELSE 'PREDICTED' END AS rt_time_kind,
  vs.arrival_delay_sec,
  vs.departure_delay_sec,
  vs.rt_stop_relationship,
  vs.stop_status,
  vs.stop_order = 1                     AS is_first_stop,
  vs.stop_order = vs.stops_total        AS is_last_stop,
  vs.is_static_trip,
  current_timestamp()                   AS _silver_ts
FROM vehicle_stops vs
JOIN vehicle_trip vt ON vt.vehicle_id = vs.vehicle_id
LEFT JOIN {B}.gtfs_stops st ON st.stop_id = vs.stop_id
"""

SQL_POSITION_CURRENT = f"""
WITH agg AS (
  SELECT vehicle_id,
    max(stops_total)                                                           AS stops_total,
    count_if(stop_status IN ('PASSED', 'AT_STOP'))                             AS stops_passed,
    max(CASE WHEN stop_status IN ('PASSED', 'AT_STOP') THEN stop_sequence END) AS last_stop_sequence,
    min(scheduled_departure_ts)                                                AS trip_scheduled_start_ts,
    max(scheduled_arrival_ts)                                                  AS trip_scheduled_end_ts,
    max_by(rt_arrival_ts, stop_sequence)                                       AS trip_rt_end_ts
  FROM vehicle_stops GROUP BY vehicle_id
),
cur AS (SELECT * FROM vehicle_stops WHERE stop_status = 'AT_STOP'),
nxt AS (SELECT * FROM vehicle_stops WHERE stop_status = 'NEXT'),
lst AS (
  SELECT vs.* FROM vehicle_stops vs JOIN agg ON agg.vehicle_id = vs.vehicle_id AND vs.stop_sequence = agg.last_stop_sequence
)
SELECT
  v.snapshot_ts,
  v.position_ts,
  v.position_age_sec,
  v.vehicle_id,
  v.license_plate,
  v.vehicle_label,
  v.wheelchair_accessible,
  v.trip_id IS NOT NULL                                 AS is_in_service,
  v.trip_id,
  v.trip_start_date,
  v.trip_schedule_relationship,
  vt.route_id,
  vt.route_short_name,
  vt.route_desc,
  vt.route_type,
  {ROUTE_TYPE_NAME.replace('route_type', 'vt.route_type')} AS route_type_name,
  vt.route_color,
  vt.direction_id,
  vt.trip_headsign,
  vt.shape_id,
  v.latitude,
  v.longitude,
  v.is_position_valid,
  v.bearing,
  v.speed_kmh,
  v.current_status,
  v.current_stop_sequence,
  -- utolsó elhagyott (vagy épp kiszolgált) megálló
  lst.stop_id                                          AS last_stop_id,
  lst_s.stop_name                                      AS last_stop_name,
  lst.rt_departure_ts                                  AS last_stop_rt_departure_ts,
  -- megálló, ahol épp áll (STOPPED_AT)
  cur.stop_id                                          AS at_stop_id,
  cur_s.stop_name                                      AS at_stop_name,
  -- következő megálló
  nxt.stop_sequence                                    AS next_stop_sequence,
  nxt.stop_id                                          AS next_stop_id,
  nxt_s.stop_name                                      AS next_stop_name,
  nxt.scheduled_arrival_ts                             AS next_stop_scheduled_arrival_ts,
  nxt.rt_arrival_ts                                    AS next_stop_rt_arrival_ts,
  -- menetfázis: a kezdő megálló felé tart / ott áll / úton / a végállomáson áll
  CASE
    WHEN v.trip_id IS NULL                       THEN 'NOT_IN_SERVICE'
    WHEN nxt.stop_order = 1                      THEN 'APPROACHING_START'
    WHEN cur.stop_order = 1                      THEN 'AT_START'
    WHEN cur.stop_order = cur.stops_total        THEN 'AT_END'
    WHEN cur.vehicle_id IS NULL AND nxt.vehicle_id IS NULL THEN 'UNKNOWN'
    ELSE 'EN_ROUTE'
  END                                                  AS trip_phase,
  -- aktuális késés (pozitív = késik):
  --   megállóban álló jármű: az indulás késése (végállomáson az érkezésé),
  --   úton lévő jármű: a következő megálló várható érkezésének késése,
  --   a kezdő megálló felé tartó jármű: a várható indulás késése (az érkezés ott a menetrend előtt van, az nem korai indulás)
  CASE
    WHEN cur.vehicle_id IS NOT NULL THEN
      CASE WHEN cur.stop_order = cur.stops_total THEN cur.arrival_delay_sec ELSE cur.departure_delay_sec END
    WHEN nxt.vehicle_id IS NOT NULL THEN
      CASE WHEN nxt.stop_order = 1 THEN nxt.departure_delay_sec ELSE nxt.arrival_delay_sec END
    ELSE lst.departure_delay_sec
  END                                                  AS delay_sec,
  agg.stops_total,
  agg.stops_passed,
  agg.stops_total - agg.stops_passed                   AS stops_remaining,
  -- pozíció az útvonalon
  round(greatest(sp.dist_along_shape_m - sp.first_stop_m, 0), 0)                      AS dist_along_route_m,
  round(sp.last_stop_m - sp.first_stop_m, 0)                                          AS route_length_m,
  round(greatest(nxt.shape_dist_traveled_m - sp.dist_along_shape_m, 0), 0)             AS dist_to_next_stop_m,
  CASE
    WHEN sp.dist_along_shape_m IS NOT NULL AND sp.last_stop_m > sp.first_stop_m
      THEN round(least(greatest((sp.dist_along_shape_m - sp.first_stop_m) / (sp.last_stop_m - sp.first_stop_m), 0), 1) * 100, 1)
    WHEN agg.stops_total > 1
      THEN round(greatest(agg.stops_passed - 1, 0) / (agg.stops_total - 1) * 100, 1)
  END                                                  AS progress_pct,
  CASE WHEN sp.dist_along_shape_m IS NOT NULL AND sp.last_stop_m > sp.first_stop_m THEN 'shape'
       WHEN agg.stops_total > 1 THEN 'stops' END       AS progress_method,
  sp.shape_match_dist_m,
  coalesce(sp.shape_match_dist_m > {OFF_ROUTE_M}, false) AS is_off_route,
  agg.trip_scheduled_start_ts,
  agg.trip_scheduled_end_ts,
  agg.trip_rt_end_ts,
  current_timestamp()                                  AS _silver_ts
FROM vp_latest v
LEFT JOIN vehicle_trip vt          ON vt.vehicle_id = v.vehicle_id
LEFT JOIN agg                      ON agg.vehicle_id = v.vehicle_id
LEFT JOIN cur                      ON cur.vehicle_id = v.vehicle_id
LEFT JOIN nxt                      ON nxt.vehicle_id = v.vehicle_id
LEFT JOIN lst                      ON lst.vehicle_id = v.vehicle_id
LEFT JOIN vehicle_shape_position sp ON sp.vehicle_id = v.vehicle_id
LEFT JOIN {B}.gtfs_stops lst_s     ON lst_s.stop_id = lst.stop_id
LEFT JOIN {B}.gtfs_stops cur_s     ON cur_s.stop_id = cur.stop_id
LEFT JOIN {B}.gtfs_stops nxt_s     ON nxt_s.stop_id = nxt.stop_id
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Táblák írása

# COMMAND ----------

for name, sql in VIEWS:
    spark.sql(f"CREATE OR REPLACE TEMP VIEW {name} AS {sql}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {S}")

spark.sql(f"""
CREATE OR REPLACE TABLE {S}.vehicle_trip_stops
COMMENT 'Úton lévő járművek aktuális menetének megállói (jármű x megálló): menetrendi és valós idejű idők, késés, státusz. Forrás: bronze gtfs_* + gtfs_rt_*. Minden futás felülírja (pillanatkép).'
AS {SQL_TRIP_STOPS}
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {S}.vehicle_position_current
COMMENT 'Járművek legfrissebb pozíciója (1 sor / jármű): viszonylat, menet, utolsó / következő megálló, megtett táv és %, késés. Forrás: bronze gtfs_* + gtfs_rt_*. Minden futás felülírja (pillanatkép).'
AS {SQL_POSITION_CURRENT}
""")

print("Kész:", f"{S}.vehicle_position_current", f"{S}.vehicle_trip_stops")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Ellenőrzés és minta

# COMMAND ----------

summary = spark.sql(f"""
SELECT
  max(snapshot_ts)                                    AS snapshot_ts,
  count(*)                                            AS vehicles,
  count_if(is_in_service)                             AS in_service,
  count_if(is_in_service AND (next_stop_id IS NOT NULL OR at_stop_id IS NOT NULL)) AS with_next_or_current_stop,
  count_if(progress_method = 'shape')                 AS progress_by_shape,
  count_if(progress_method = 'stops')                 AS progress_by_stops,
  count_if(is_in_service AND progress_pct IS NULL)    AS in_service_without_progress,
  count_if(is_off_route)                              AS off_route,
  count_if(trip_phase = 'EN_ROUTE')                   AS en_route,
  count_if(delay_sec IS NOT NULL)                     AS with_delay,
  percentile_approx(delay_sec, 0.5)                   AS delay_p50_sec,
  percentile_approx(shape_match_dist_m, 0.95)         AS shape_match_p95_m,
  max(position_age_sec)                               AS max_position_age_sec
FROM {S}.vehicle_position_current
""")
display(summary)

stops_summary = spark.sql(f"""
SELECT stop_status, count(*) AS rows, count(rt_arrival_ts) AS with_rt_arrival,
       count(scheduled_arrival_ts) AS with_schedule, count(DISTINCT vehicle_id) AS vehicles
FROM {S}.vehicle_trip_stops GROUP BY stop_status ORDER BY stop_status
""")
display(stops_summary)

# Alapvető konzisztencia: járművenként pontosan 1 sor, és minden úton lévő járműnek van megállólistája
dup = spark.sql(f"SELECT count(*) - count(DISTINCT vehicle_id) AS d FROM {S}.vehicle_position_current").first().d
no_stops = spark.sql(f"""
SELECT count(*) AS n FROM {S}.vehicle_position_current p
WHERE p.is_in_service AND NOT EXISTS (SELECT 1 FROM {S}.vehicle_trip_stops s WHERE s.vehicle_id = p.vehicle_id)
""").first().n
assert dup == 0, f"vehicle_position_current: {dup} duplikált vehicle_id"
print(f"duplikált vehicle_id: {dup}, úton lévő jármű megállólista nélkül: {no_stops}")

# COMMAND ----------

# Minta: hol tartanak most a 4-es és 6-os villamosok
display(spark.sql(f"""
SELECT route_short_name, trip_headsign, vehicle_id, license_plate, trip_phase, current_status,
       last_stop_name, next_stop_name, dist_to_next_stop_m, progress_pct, delay_sec, speed_kmh, position_ts
FROM {S}.vehicle_position_current
WHERE route_short_name IN ('4', '6')
ORDER BY route_short_name, direction_id, progress_pct
"""))

# COMMAND ----------

# Minta: egy jármű teljes útvonala
sample_vehicle = spark.sql(f"""
SELECT vehicle_id FROM {S}.vehicle_position_current
WHERE progress_method = 'shape' AND progress_pct BETWEEN 30 AND 70 ORDER BY vehicle_id LIMIT 1
""").first()
if sample_vehicle:
    display(spark.sql(f"""
    SELECT stop_order, stop_status, stop_name, scheduled_arrival_ts, rt_arrival_ts, rt_time_kind, arrival_delay_sec,
           shape_dist_traveled_m
    FROM {S}.vehicle_trip_stops WHERE vehicle_id = '{sample_vehicle.vehicle_id}' ORDER BY stop_order
    """))

# COMMAND ----------

import json

dbutils.notebook.exit(json.dumps(summary.first().asDict(), default=str))
