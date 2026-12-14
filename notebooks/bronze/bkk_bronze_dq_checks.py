# Databricks notebook source
# MAGIC %md
# MAGIC # BKK bronze adatminőség-ellenőrzés (DQ)
# MAGIC
# MAGIC A `bkk_opendata_ingest` notebook által írt bronze táblák ellenőrzése:
# MAGIC - **Statikus GTFS** (`gtfs_*`): kulcs-egyediség, referenciális integritás, típusosíthatóság, értéktartományok, időrend, feed érvényesség.
# MAGIC - **GTFS-realtime** (`gtfs_rt_*`): entity-típus konzisztencia, duplikáció, koordináták, frissesség, egyezés a statikus GTFS-szel, számolt késés.
# MAGIC
# MAGIC Minden ellenőrzés egy számot ad vissza, amit egy szabály értékel:
# MAGIC - `error` súlyosság: hibás adatot jelez → `FAIL`
# MAGIC - `warn` súlyosság: ismert BKK-sajátosság vagy figyelendő jelenség → `WARN`
# MAGIC
# MAGIC Az eredmények a `bkk_<env>.bronze.dq_check_results` táblába kerülnek (`persist_results=true`), és `fail_on_error=true` esetén a notebook hibával áll le, ha van `FAIL` (így jobban a következő lépés nem fut le).
# MAGIC
# MAGIC A 4. szekció (profilozás) csak tájékoztató: mezőkitöltöttség és kategóriaeloszlások.

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
dbutils.widgets.dropdown("persist_results", "true", ["true", "false"])
dbutils.widgets.dropdown("fail_on_error", "false", ["false", "true"])
dbutils.widgets.dropdown("run_profiling", "true", ["true", "false"])

ENV = dbutils.widgets.get("env")
PERSIST = dbutils.widgets.get("persist_results") == "true"
FAIL_ON_ERROR = dbutils.widgets.get("fail_on_error") == "true"
RUN_PROFILING = dbutils.widgets.get("run_profiling") == "true"

CATALOG = f"bkk_{ENV}"
SCHEMA = "bronze"
B = f"`{CATALOG}`.`{SCHEMA}`"
RESULTS_TABLE = f"{B}.`dq_check_results`"

# Budapest környéki befoglaló téglalap (lat_min, lat_max, lon_min, lon_max)
BBOX = (47.0, 47.8, 18.6, 19.6)
LOCAL_TZ = "Europe/Budapest"

print(f"env={ENV} persist_results={PERSIST} fail_on_error={FAIL_ON_ERROR} run_profiling={RUN_PROFILING}")

# COMMAND ----------

import datetime as dt
import uuid

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

STATIC_TABLES = [
    "gtfs_agency", "gtfs_calendar_dates", "gtfs_feed_info", "gtfs_pathways", "gtfs_routes",
    "gtfs_shapes", "gtfs_stop_times", "gtfs_stops", "gtfs_translations", "gtfs_trips",
]
RT_TABLES = ["gtfs_rt_vehicle_positions", "gtfs_rt_trip_updates", "gtfs_rt_alerts"]


def table_exists(name: str) -> bool:
    return spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.{name}")


missing = [t for t in STATIC_TABLES + RT_TABLES if not table_exists(t)]
if missing:
    print(f"⚠️ Hiányzó táblák (az ezekre vonatkozó ellenőrzések FAIL-t kapnak): {missing}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Ellenőrzések definíciója
# MAGIC Mezők: `check_id`, `layer`, `table`, `description`, `severity` (`error`/`warn`), `sql` (egyetlen `v` értéket ad vissza; `{B}` = `bkk_<env>.bronze`), és a szabály: `min` / `max` (zárt intervallum, `None` = nincs korlát).

# COMMAND ----------

def chk(check_id, layer, table, description, severity, sql, min_v=None, max_v=None):
    return dict(check_id=check_id, layer=layer, table=table, description=description,
                severity=severity, sql=sql, min_v=min_v, max_v=max_v)


lat_min, lat_max, lon_min, lon_max = BBOX

# GTFS idő (H:MM:SS, 24 óra fölé is mehet) -> másodperc
def gtfs_secs(col):
    return f"(int(split({col},':')[0])*3600 + int(split({col},':')[1])*60 + int(split({col},':')[2]))"


CHECKS = [
    # ---------------- Statikus GTFS: volumen ----------------
    *[chk(f"static_rows_{t}", "static", t, "A tábla nem üres", "error", f"SELECT count(*) v FROM {{B}}.{t}", min_v=1)
      for t in STATIC_TABLES],

    # ---------------- Statikus GTFS: kulcs-egyediség ----------------
    chk("static_pk_stops", "static", "gtfs_stops", "stop_id egyedi", "error",
        "SELECT count(*) - count(DISTINCT stop_id) v FROM {B}.gtfs_stops", max_v=0),
    chk("static_pk_routes", "static", "gtfs_routes", "route_id egyedi", "error",
        "SELECT count(*) - count(DISTINCT route_id) v FROM {B}.gtfs_routes", max_v=0),
    chk("static_pk_trips", "static", "gtfs_trips", "trip_id egyedi", "error",
        "SELECT count(*) - count(DISTINCT trip_id) v FROM {B}.gtfs_trips", max_v=0),
    chk("static_pk_stop_times", "static", "gtfs_stop_times", "(trip_id, stop_sequence) egyedi", "error",
        "SELECT count(*) - count(DISTINCT trip_id, stop_sequence) v FROM {B}.gtfs_stop_times", max_v=0),
    chk("static_pk_shapes", "static", "gtfs_shapes", "(shape_id, shape_pt_sequence) egyedi", "error",
        "SELECT count(*) - count(DISTINCT shape_id, shape_pt_sequence) v FROM {B}.gtfs_shapes", max_v=0),
    chk("static_pk_calendar_dates", "static", "gtfs_calendar_dates", "(service_id, date) egyedi", "error",
        "SELECT count(*) - count(DISTINCT service_id, date) v FROM {B}.gtfs_calendar_dates", max_v=0),
    chk("static_pk_pathways", "static", "gtfs_pathways", "pathway_id egyedi", "error",
        "SELECT count(*) - count(DISTINCT pathway_id) v FROM {B}.gtfs_pathways", max_v=0),

    # ---------------- Statikus GTFS: kötelező mezők ----------------
    chk("static_req_stop_times", "static", "gtfs_stop_times", "trip_id/stop_id/stop_sequence/arrival/departure nem üres", "error",
        "SELECT count_if(trip_id IS NULL OR stop_id IS NULL OR stop_sequence IS NULL OR arrival_time IS NULL OR departure_time IS NULL) v FROM {B}.gtfs_stop_times", max_v=0),
    chk("static_req_stops", "static", "gtfs_stops", "stop_id/stop_name/stop_lat/stop_lon nem üres", "error",
        "SELECT count_if(stop_id IS NULL OR stop_name IS NULL OR stop_lat IS NULL OR stop_lon IS NULL) v FROM {B}.gtfs_stops", max_v=0),
    chk("static_req_trips", "static", "gtfs_trips", "trip_id/route_id/service_id nem üres", "error",
        "SELECT count_if(trip_id IS NULL OR route_id IS NULL OR service_id IS NULL) v FROM {B}.gtfs_trips", max_v=0),
    chk("static_req_routes", "static", "gtfs_routes", "route_id/route_type és short_name vagy long_name nem üres", "error",
        "SELECT count_if(route_id IS NULL OR route_type IS NULL OR coalesce(route_short_name, route_long_name) IS NULL) v FROM {B}.gtfs_routes", max_v=0),

    # ---------------- Statikus GTFS: referenciális integritás ----------------
    chk("static_fk_stop_times_trip", "static", "gtfs_stop_times", "stop_times.trip_id → trips", "error",
        "SELECT count(*) v FROM {B}.gtfs_stop_times x LEFT ANTI JOIN {B}.gtfs_trips t USING (trip_id)", max_v=0),
    chk("static_fk_stop_times_stop", "static", "gtfs_stop_times", "stop_times.stop_id → stops", "error",
        "SELECT count(*) v FROM {B}.gtfs_stop_times x LEFT ANTI JOIN {B}.gtfs_stops s USING (stop_id)", max_v=0),
    chk("static_fk_trips_route", "static", "gtfs_trips", "trips.route_id → routes", "error",
        "SELECT count(*) v FROM {B}.gtfs_trips x LEFT ANTI JOIN {B}.gtfs_routes r USING (route_id)", max_v=0),
    chk("static_fk_trips_shape", "static", "gtfs_trips", "trips.shape_id → shapes", "error",
        "SELECT count(*) v FROM {B}.gtfs_trips x LEFT ANTI JOIN (SELECT DISTINCT shape_id FROM {B}.gtfs_shapes) s USING (shape_id) WHERE x.shape_id IS NOT NULL", max_v=0),
    chk("static_fk_trips_service", "static", "gtfs_trips", "trips.service_id → calendar_dates", "error",
        "SELECT count(*) v FROM {B}.gtfs_trips x LEFT ANTI JOIN (SELECT DISTINCT service_id FROM {B}.gtfs_calendar_dates) c USING (service_id)", max_v=0),
    chk("static_fk_routes_agency", "static", "gtfs_routes", "routes.agency_id → agency", "error",
        "SELECT count(*) v FROM {B}.gtfs_routes x LEFT ANTI JOIN {B}.gtfs_agency a USING (agency_id)", max_v=0),
    chk("static_fk_parent_station", "static", "gtfs_stops", "stops.parent_station → stops", "error",
        "SELECT count(*) v FROM {B}.gtfs_stops x LEFT ANTI JOIN {B}.gtfs_stops p ON x.parent_station = p.stop_id WHERE x.parent_station IS NOT NULL", max_v=0),
    chk("static_fk_pathways", "static", "gtfs_pathways", "pathways.from/to_stop_id → stops", "error",
        """SELECT count_if(f.stop_id IS NULL OR t.stop_id IS NULL) v FROM {B}.gtfs_pathways x
           LEFT JOIN {B}.gtfs_stops f ON x.from_stop_id = f.stop_id
           LEFT JOIN {B}.gtfs_stops t ON x.to_stop_id = t.stop_id""", max_v=0),
    chk("static_trips_without_stop_times", "static", "gtfs_trips", "Minden tripnek van stop_times sora", "error",
        "SELECT count(*) v FROM {B}.gtfs_trips t LEFT ANTI JOIN (SELECT DISTINCT trip_id FROM {B}.gtfs_stop_times) s USING (trip_id)", max_v=0),
    chk("static_routes_without_trips", "static", "gtfs_routes", "Route-ok trip nélkül (ismert: néhány db)", "warn",
        "SELECT count(*) v FROM {B}.gtfs_routes r LEFT ANTI JOIN {B}.gtfs_trips t USING (route_id)", max_v=20),
    chk("static_stops_unused", "static", "gtfs_stops", "Megállók (location_type 0) stop_times nélkül (ismert: ~200 db)", "warn",
        "SELECT count(*) v FROM {B}.gtfs_stops s LEFT ANTI JOIN (SELECT DISTINCT stop_id FROM {B}.gtfs_stop_times) st USING (stop_id) WHERE coalesce(s.location_type, '0') = '0'", max_v=500),

    # ---------------- Statikus GTFS: típusosíthatóság és tartományok ----------------
    chk("static_cast_stops_coords", "static", "gtfs_stops", "stop_lat/lon double-re alakítható", "error",
        "SELECT count_if(try_cast(stop_lat AS double) IS NULL OR try_cast(stop_lon AS double) IS NULL) v FROM {B}.gtfs_stops", max_v=0),
    chk("static_bbox_stops", "static", "gtfs_stops", "Megállók Budapest környékén", "error",
        f"SELECT count_if(double(stop_lat) NOT BETWEEN {lat_min} AND {lat_max} OR double(stop_lon) NOT BETWEEN {lon_min} AND {lon_max}) v FROM {{B}}.gtfs_stops", max_v=0),
    chk("static_cast_shapes", "static", "gtfs_shapes", "shapes lat/lon/sequence/dist számra alakítható", "error",
        "SELECT count_if(try_cast(shape_pt_lat AS double) IS NULL OR try_cast(shape_pt_lon AS double) IS NULL OR try_cast(shape_pt_sequence AS int) IS NULL OR (shape_dist_traveled IS NOT NULL AND try_cast(shape_dist_traveled AS double) IS NULL)) v FROM {B}.gtfs_shapes", max_v=0),
    chk("static_bbox_shapes", "static", "gtfs_shapes", "Shape pontok Budapest környékén", "error",
        f"SELECT count_if(double(shape_pt_lat) NOT BETWEEN {lat_min} AND {lat_max} OR double(shape_pt_lon) NOT BETWEEN {lon_min} AND {lon_max}) v FROM {{B}}.gtfs_shapes", max_v=0),
    chk("static_time_format", "static", "gtfs_stop_times", "arrival/departure_time H:MM:SS formátum", "error",
        "SELECT count_if(NOT arrival_time RLIKE '^[0-9]{1,2}:[0-5][0-9]:[0-5][0-9]$' OR NOT departure_time RLIKE '^[0-9]{1,2}:[0-5][0-9]:[0-5][0-9]$') v FROM {B}.gtfs_stop_times", max_v=0),
    chk("static_time_max_hour", "static", "gtfs_stop_times", "Legnagyobb óra érték (24+ = éjfél utáni járat, max 47)", "error",
        "SELECT max(int(split(arrival_time, ':')[0])) v FROM {B}.gtfs_stop_times", min_v=0, max_v=47),
    chk("static_cast_stop_sequence", "static", "gtfs_stop_times", "stop_sequence int-re alakítható", "error",
        "SELECT count_if(try_cast(stop_sequence AS int) IS NULL) v FROM {B}.gtfs_stop_times", max_v=0),
    chk("static_cast_calendar_date", "static", "gtfs_calendar_dates", "date yyyyMMdd formátum", "error",
        "SELECT count_if(try_to_date(date, 'yyyyMMdd') IS NULL) v FROM {B}.gtfs_calendar_dates", max_v=0),
    chk("static_exception_type", "static", "gtfs_calendar_dates", "exception_type ∈ {1,2}", "error",
        "SELECT count_if(exception_type NOT IN ('1','2')) v FROM {B}.gtfs_calendar_dates", max_v=0),
    chk("static_route_type", "static", "gtfs_routes", "route_type érvényes GTFS (0-12) vagy kiterjesztett (100-1702) kód", "error",
        "SELECT count_if(NOT (int(route_type) BETWEEN 0 AND 12 OR int(route_type) BETWEEN 100 AND 1702)) v FROM {B}.gtfs_routes", max_v=0),
    chk("static_route_colors", "static", "gtfs_routes", "route_color/text_color 6 jegyű hex", "error",
        "SELECT count_if(NOT coalesce(route_color, '000000') RLIKE '^[0-9A-Fa-f]{6}$' OR NOT coalesce(route_text_color, '000000') RLIKE '^[0-9A-Fa-f]{6}$') v FROM {B}.gtfs_routes", max_v=0),
    chk("static_direction_id", "static", "gtfs_trips", "direction_id ∈ {0,1}", "error",
        "SELECT count_if(direction_id IS NOT NULL AND direction_id NOT IN ('0','1')) v FROM {B}.gtfs_trips", max_v=0),

    # ---------------- Statikus GTFS: időrend ----------------
    chk("static_stop_times_order", "static", "gtfs_stop_times",
        "Tripen belül: arrival ≤ departure, az idő és a shape_dist_traveled nem csökken", "error",
        f"""SELECT count_if(arr > dep OR (prev_dep IS NOT NULL AND arr < prev_dep) OR (prev_dist IS NOT NULL AND dist < prev_dist)) v
            FROM (SELECT {gtfs_secs('arrival_time')} arr, {gtfs_secs('departure_time')} dep, double(shape_dist_traveled) dist,
                         lag({gtfs_secs('departure_time')}) OVER (PARTITION BY trip_id ORDER BY int(stop_sequence)) prev_dep,
                         lag(double(shape_dist_traveled)) OVER (PARTITION BY trip_id ORDER BY int(stop_sequence)) prev_dist
                  FROM {{B}}.gtfs_stop_times)""", max_v=0),

    # ---------------- Statikus GTFS: feed érvényesség és betöltés ----------------
    chk("static_feed_not_expired", "static", "gtfs_feed_info", "feed_end_date - mai nap (nap), nem járt le", "error",
        "SELECT datediff(to_date(max(feed_end_date), 'yyyyMMdd'), current_date()) v FROM {B}.gtfs_feed_info", min_v=0),
    chk("static_feed_started", "static", "gtfs_feed_info", "feed_start_date - mai nap (nap), már érvényes", "warn",
        "SELECT datediff(to_date(min(feed_start_date), 'yyyyMMdd'), current_date()) v FROM {B}.gtfs_feed_info", max_v=0),
    chk("static_single_load", "static", "gtfs_stop_times", "Egy betöltés (load_id) van a táblában", "error",
        "SELECT count(DISTINCT _load_id) v FROM {B}.gtfs_stop_times", min_v=1, max_v=1),
    chk("static_consistent_load", "static", "*", "Minden statikus tábla ugyanabból a betöltésből (load_id) jön", "error",
        "SELECT count(DISTINCT _load_id) v FROM ("
        + " UNION ".join(f"SELECT DISTINCT _load_id FROM {{B}}.{t}" for t in STATIC_TABLES)
        + ")",
        min_v=1, max_v=1),
    chk("static_load_age_days", "static", "gtfs_static_load_log", "Utolsó statikus betöltés kora (nap)", "warn",
        "SELECT datediff(current_date(), to_date(max(loaded_at))) v FROM {B}.gtfs_static_load_log", max_v=7),

    # ---------------- Realtime: volumen, entity-típus, duplikáció ----------------
    *[chk(f"rt_rows_{t}", "realtime", t, "A tábla nem üres", "error", f"SELECT count(*) v FROM {{B}}.{t}", min_v=1)
      for t in RT_TABLES],
    *[chk(f"rt_null_entity_{t}", "realtime", t, "Nincs NULL entity (üres feed)", "error",
          f"SELECT count_if(entity IS NULL) v FROM {{B}}.{t}", max_v=0) for t in RT_TABLES],
    *[chk(f"rt_dup_{t}", "realtime", t, "(feed_ts, entity.id) egyedi", "error",
          f"SELECT count(*) - count(DISTINCT feed_ts, entity.id) v FROM {{B}}.{t}", max_v=0) for t in RT_TABLES],
    *[chk(f"rt_file_per_feed_{t}", "realtime", t, "Egy feed snapshot = egy fájl (nincs duplán betöltött feed)", "warn",
          f"SELECT count(DISTINCT _source_file) - count(DISTINCT feed_ts) v FROM {{B}}.{t}", max_v=0) for t in RT_TABLES],
    *[chk(f"rt_feed_age_hours_{t}", "realtime", t, "Legfrissebb feed kora (óra)", "warn",
          f"SELECT (unix_timestamp(current_timestamp()) - unix_timestamp(max(feed_ts))) / 3600 v FROM {{B}}.{t}", max_v=24)
      for t in RT_TABLES],
    chk("rt_vp_entity_type", "realtime", "gtfs_rt_vehicle_positions", "Csak vehicle entity", "error",
        "SELECT count_if(entity.vehicle IS NULL OR entity.trip_update IS NOT NULL OR entity.alert IS NOT NULL) v FROM {B}.gtfs_rt_vehicle_positions", max_v=0),
    chk("rt_tu_entity_type", "realtime", "gtfs_rt_trip_updates", "Csak trip_update vagy shape entity", "error",
        "SELECT count_if((entity.trip_update IS NULL AND entity.shape IS NULL) OR entity.vehicle IS NOT NULL OR entity.alert IS NOT NULL) v FROM {B}.gtfs_rt_trip_updates", max_v=0),
    chk("rt_al_entity_type", "realtime", "gtfs_rt_alerts", "Csak alert entity", "error",
        "SELECT count_if(entity.alert IS NULL OR entity.vehicle IS NOT NULL OR entity.trip_update IS NOT NULL) v FROM {B}.gtfs_rt_alerts", max_v=0),

    # ---------------- Realtime: járműpozíciók ----------------
    chk("rt_vp_required", "realtime", "gtfs_rt_vehicle_positions", "vehicle.id, position, timestamp kitöltve", "error",
        "SELECT count_if(entity.vehicle.vehicle.id IS NULL OR entity.vehicle.position.latitude IS NULL OR entity.vehicle.position.longitude IS NULL OR entity.vehicle.timestamp IS NULL) v FROM {B}.gtfs_rt_vehicle_positions", max_v=0),
    chk("rt_vp_bbox", "realtime", "gtfs_rt_vehicle_positions", "Pozíció Budapest környékén, nincs (0,0)", "error",
        f"SELECT count_if(entity.vehicle.position.latitude NOT BETWEEN {lat_min} AND {lat_max} OR entity.vehicle.position.longitude NOT BETWEEN {lon_min} AND {lon_max}) v FROM {{B}}.gtfs_rt_vehicle_positions", max_v=0),
    chk("rt_vp_bearing", "realtime", "gtfs_rt_vehicle_positions", "bearing 0-360 fok között", "error",
        "SELECT count_if(entity.vehicle.position.bearing NOT BETWEEN 0 AND 360) v FROM {B}.gtfs_rt_vehicle_positions", max_v=0),
    chk("rt_vp_speed_max", "realtime", "gtfs_rt_vehicle_positions", "Maximális sebesség (m/s), max 40 m/s = 144 km/h", "warn",
        "SELECT coalesce(max(entity.vehicle.position.speed), 0) v FROM {B}.gtfs_rt_vehicle_positions", min_v=0, max_v=40),
    chk("rt_vp_future_ts", "realtime", "gtfs_rt_vehicle_positions", "Jármű időbélyeg nem későbbi a feednél (>60 mp)", "warn",
        "SELECT count_if(entity.vehicle.timestamp - unix_timestamp(feed_ts) > 60) v FROM {B}.gtfs_rt_vehicle_positions", max_v=0),
    chk("rt_vp_lag_p99", "realtime", "gtfs_rt_vehicle_positions", "Jármű időbélyeg késése a feedhez képest, p99 (mp)", "warn",
        "SELECT percentile_approx(unix_timestamp(feed_ts) - entity.vehicle.timestamp, 0.99) v FROM {B}.gtfs_rt_vehicle_positions", max_v=120),
    chk("rt_vp_route_mismatch", "realtime", "gtfs_rt_vehicle_positions", "RT route_id = statikus trip route_id-ja", "error",
        """SELECT count(*) v FROM {B}.gtfs_rt_vehicle_positions v JOIN {B}.gtfs_trips t ON v.entity.vehicle.trip.trip_id = t.trip_id
           WHERE v.entity.vehicle.trip.route_id <> t.route_id""", max_v=0),
    chk("rt_vp_trip_not_in_static", "realtime", "gtfs_rt_vehicle_positions", "Nem ADDED trip_id hiányzik a statikusból", "warn",
        """SELECT count(*) v FROM {B}.gtfs_rt_vehicle_positions v LEFT ANTI JOIN {B}.gtfs_trips t ON v.entity.vehicle.trip.trip_id = t.trip_id
           WHERE v.entity.vehicle.trip.trip_id IS NOT NULL AND coalesce(v.entity.vehicle.trip.schedule_relationship, '') <> 'ADDED'""", max_v=0),

    # ---------------- Realtime: trip update-ek ----------------
    chk("rt_tu_required", "realtime", "gtfs_rt_trip_updates", "trip_id, start_date, schedule_relationship kitöltve", "error",
        "SELECT count_if(entity.trip_update.trip.trip_id IS NULL OR entity.trip_update.trip.start_date IS NULL OR entity.trip_update.trip.schedule_relationship IS NULL) v FROM {B}.gtfs_rt_trip_updates WHERE entity.trip_update IS NOT NULL", max_v=0),
    chk("rt_tu_trip_not_in_static", "realtime", "gtfs_rt_trip_updates", "Nem ADDED trip_id hiányzik a statikusból, legutolsó feed (ismert: ~20 CANCELED)", "warn",
        """SELECT count(*) v FROM {B}.gtfs_rt_trip_updates tu LEFT ANTI JOIN {B}.gtfs_trips t ON tu.entity.trip_update.trip.trip_id = t.trip_id
           WHERE tu.entity.trip_update IS NOT NULL AND tu.entity.trip_update.trip.schedule_relationship <> 'ADDED'
             AND tu.feed_ts = (SELECT max(feed_ts) FROM {B}.gtfs_rt_trip_updates)""", max_v=50),
    chk("rt_tu_stu_matches_static", "realtime", "gtfs_rt_trip_updates",
        "stop_time_update (trip_id, stop_sequence, stop_id) megvan a stop_times-ban, legutolsó feed, nem ADDED trip", "error",
        """SELECT count(*) v FROM (
             SELECT entity.trip_update.trip.trip_id trip_id, stu.stop_sequence, stu.stop_id
             FROM {B}.gtfs_rt_trip_updates LATERAL VIEW explode(entity.trip_update.stop_time_update) e AS stu
             WHERE feed_ts = (SELECT max(feed_ts) FROM {B}.gtfs_rt_trip_updates)
               AND entity.trip_update.trip.schedule_relationship = 'SCHEDULED') x
           LEFT ANTI JOIN {B}.gtfs_stop_times st ON x.trip_id = st.trip_id AND x.stop_sequence = int(st.stop_sequence) AND x.stop_id = st.stop_id""",
        max_v=0),
    chk("rt_tu_arr_after_dep", "realtime", "gtfs_rt_trip_updates", "stop_time_update: arrival.time ≤ departure.time", "error",
        """SELECT count_if(stu.arrival.time > stu.departure.time) v
           FROM {B}.gtfs_rt_trip_updates LATERAL VIEW explode(entity.trip_update.stop_time_update) e AS stu""", max_v=0),
    chk("rt_tu_delay_p50", "realtime", "gtfs_rt_trip_updates",
        "Számolt késés mediánja (mp), legutolsó feed, SCHEDULED megállók (a BKK nem küld delay-t)", "warn",
        f"""WITH tu AS (
              SELECT entity.trip_update.trip.trip_id trip_id, entity.trip_update.trip.start_date start_date, stu
              FROM {{B}}.gtfs_rt_trip_updates LATERAL VIEW explode(entity.trip_update.stop_time_update) e AS stu
              WHERE feed_ts = (SELECT max(feed_ts) FROM {{B}}.gtfs_rt_trip_updates) AND stu.schedule_relationship = 'SCHEDULED')
            SELECT percentile_approx(tu.stu.arrival.time - (unix_timestamp(to_utc_timestamp(to_timestamp(tu.start_date, 'yyyyMMdd'), '{LOCAL_TZ}')) + {gtfs_secs('st.arrival_time')}), 0.5) v
            FROM tu JOIN {{B}}.gtfs_stop_times st ON st.trip_id = tu.trip_id AND int(st.stop_sequence) = tu.stu.stop_sequence""",
        min_v=-300, max_v=900),

    # ---------------- Realtime: alertek ----------------
    chk("rt_al_period_order", "realtime", "gtfs_rt_alerts", "active_period: end ≥ start", "error",
        "SELECT count_if(exists(entity.alert.active_period, p -> p.end > 0 AND p.end < p.start)) v FROM {B}.gtfs_rt_alerts", max_v=0),
    chk("rt_al_hu_header", "realtime", "gtfs_rt_alerts", "Van magyar header_text", "warn",
        "SELECT count_if(NOT exists(entity.alert.header_text.translation, t -> t.language = 'hu')) v FROM {B}.gtfs_rt_alerts", max_v=0),
    chk("rt_al_informed_entity", "realtime", "gtfs_rt_alerts", "Van informed_entity", "error",
        "SELECT count_if(coalesce(size(entity.alert.informed_entity), 0) = 0) v FROM {B}.gtfs_rt_alerts", max_v=0),
]

print(f"{len(CHECKS)} ellenőrzés definiálva")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Futtatás

# COMMAND ----------

RUN_ID = str(uuid.uuid4())
RUN_TS = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def evaluate(c):
    sql = c["sql"].replace("{B}", B)
    value, status, error = None, None, None
    try:
        row = spark.sql(sql).first()
        value = None if row is None or row["v"] is None else float(row["v"])
        ok = value is not None \
            and (c["min_v"] is None or value >= c["min_v"]) \
            and (c["max_v"] is None or value <= c["max_v"])
        status = "PASS" if ok else ("FAIL" if c["severity"] == "error" else "WARN")
    except Exception as e:  # hiányzó tábla, oszlop stb.
        status, error = "FAIL", str(e).splitlines()[0][:500]
    rule = f"[{'-∞' if c['min_v'] is None else c['min_v']}, {'∞' if c['max_v'] is None else c['max_v']}]"
    icon = {"PASS": "✅", "WARN": "⚠️", "FAIL": "❌"}[status]
    print(f"{icon} {status:4} {c['check_id']:<40} v={value} szabály={rule}" + (f"  HIBA: {error}" if error else ""))
    return (RUN_ID, RUN_TS, ENV, c["check_id"], c["layer"], c["table"], c["description"], c["severity"],
            rule, value, status, error)


results = [evaluate(c) for c in CHECKS]

RESULT_SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("run_ts", TimestampType()), StructField("env", StringType()),
    StructField("check_id", StringType()), StructField("layer", StringType()), StructField("table_name", StringType()),
    StructField("description", StringType()), StructField("severity", StringType()), StructField("rule", StringType()),
    StructField("value", DoubleType()), StructField("status", StringType()), StructField("error", StringType()),
])
results_df = spark.createDataFrame(results, RESULT_SCHEMA)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Eredmények

# COMMAND ----------

summary = {s: sum(1 for r in results if r[10] == s) for s in ("PASS", "WARN", "FAIL")}
print(f"Összesen {len(results)} ellenőrzés: ✅ PASS {summary['PASS']}  ⚠️ WARN {summary['WARN']}  ❌ FAIL {summary['FAIL']}")

display(
    results_df.select("status", "severity", "layer", "table_name", "check_id", "description", "value", "rule", "error")
    .orderBy(F.expr("CASE status WHEN 'FAIL' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END"), "layer", "table_name", "check_id")
)

if PERSIST:
    results_df.write.mode("append").saveAsTable(RESULTS_TABLE)
    print(f"Eredmények elmentve: {RESULTS_TABLE} (run_id={RUN_ID})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Profilozás (tájékoztató)
# MAGIC ### 4.1 Statikus táblák: NULL / üres / distinct oszloponként

# COMMAND ----------

def profile_static(table: str):
    cols = [c for c in spark.table(f"{B}.{table}").columns if not c.startswith("_")]
    aggs = []
    for c in cols:
        aggs += [
            (F.count(F.lit(1)) - F.count(F.col(f"`{c}`"))).alias(f"n__{c}"),
            F.count_if(F.trim(F.col(f"`{c}`")) == "").alias(f"e__{c}"),
            F.approx_count_distinct(F.col(f"`{c}`")).alias(f"d__{c}"),
        ]
    row = spark.table(f"{B}.{table}").agg(F.count(F.lit(1)).alias("rows"), *aggs).first()
    return [(table, c, row["rows"], row[f"n__{c}"], row[f"e__{c}"],
             round(100.0 * (row[f"n__{c}"] + row[f"e__{c}"]) / row["rows"], 2) if row["rows"] else None,
             row[f"d__{c}"]) for c in cols]


if RUN_PROFILING:
    prof = [r for t in STATIC_TABLES if table_exists(t) for r in profile_static(t)]
    display(
        spark.createDataFrame(prof, "table_name string, column_name string, rows long, nulls long, empties long, pct_missing double, approx_distinct long")
        .orderBy("table_name", F.desc("pct_missing"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.2 Realtime: mezőkitöltöttség (%)

# COMMAND ----------

def fill_rates(table: str, fields: dict, where: str = "true"):
    exprs = ", ".join(f"round(100 * count({path}) / count(*), 1) AS `{name}`" for name, path in fields.items())
    return spark.sql(f"SELECT '{table}' AS table_name, count(*) AS rows, {exprs} FROM {B}.{table} WHERE {where}")


if RUN_PROFILING:
    display(fill_rates("gtfs_rt_vehicle_positions", {
        "vehicle_id": "entity.vehicle.vehicle.id", "label": "entity.vehicle.vehicle.label",
        "trip_id": "entity.vehicle.trip.trip_id", "route_id": "entity.vehicle.trip.route_id",
        "direction_id": "entity.vehicle.trip.direction_id", "bearing": "entity.vehicle.position.bearing",
        "speed": "entity.vehicle.position.speed", "stop_id": "entity.vehicle.stop_id",
        "current_status": "entity.vehicle.current_status", "occupancy_status": "entity.vehicle.occupancy_status",
        "congestion_level": "entity.vehicle.congestion_level",
    }))
    display(fill_rates("gtfs_rt_trip_updates", {
        "trip_id": "entity.trip_update.trip.trip_id", "route_id": "entity.trip_update.trip.route_id",
        "vehicle_id": "entity.trip_update.vehicle.id", "timestamp": "entity.trip_update.timestamp",
        "trip_delay": "entity.trip_update.delay",
    }, where="entity.trip_update IS NOT NULL"))
    display(spark.sql(f"""
        SELECT stu.schedule_relationship, count(*) AS rows,
               round(100 * count(stu.arrival.time) / count(*), 1) AS arrival_time,
               round(100 * count(stu.arrival.delay) / count(*), 1) AS arrival_delay,
               round(100 * count(stu.arrival.uncertainty) / count(*), 1) AS arrival_uncertainty,
               round(100 * count(stu.departure.time) / count(*), 1) AS departure_time
        FROM {B}.gtfs_rt_trip_updates LATERAL VIEW explode(entity.trip_update.stop_time_update) e AS stu
        GROUP BY 1 ORDER BY 2 DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.3 Kategóriaeloszlások

# COMMAND ----------

if RUN_PROFILING:
    display(spark.sql(f"""
        SELECT 'vp.current_status' AS field, entity.vehicle.current_status AS value, count(*) AS n FROM {B}.gtfs_rt_vehicle_positions GROUP BY 1, 2
        UNION ALL SELECT 'vp.trip.schedule_relationship', entity.vehicle.trip.schedule_relationship, count(*) FROM {B}.gtfs_rt_vehicle_positions GROUP BY 1, 2
        UNION ALL SELECT 'tu.trip.schedule_relationship', entity.trip_update.trip.schedule_relationship, count(*) FROM {B}.gtfs_rt_trip_updates WHERE entity.trip_update IS NOT NULL GROUP BY 1, 2
        UNION ALL SELECT 'alert.cause / effect', concat(entity.alert.cause, ' / ', entity.alert.effect), count(DISTINCT entity.id) FROM {B}.gtfs_rt_alerts GROUP BY 1, 2
        UNION ALL SELECT 'routes.route_type', route_type, count(*) FROM {B}.gtfs_routes GROUP BY 1, 2
        UNION ALL SELECT 'stops.location_type', location_type, count(*) FROM {B}.gtfs_stops GROUP BY 1, 2
        ORDER BY 1, 3 DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Kilépés

# COMMAND ----------

if FAIL_ON_ERROR and summary["FAIL"] > 0:
    failed = [r[3] for r in results if r[10] == "FAIL"]
    raise AssertionError(f"{summary['FAIL']} DQ ellenőrzés FAIL: {failed}")

dbutils.notebook.exit(f"PASS={summary['PASS']} WARN={summary['WARN']} FAIL={summary['FAIL']}")
