# Databricks notebook source
# DBTITLE 1,Install GTFS-RT bindings
# keep protobuf <7: databricks-sdk / grpcio-status in the runtime require it
%pip install -q gtfs-realtime-bindings "protobuf>=6.31.1,<7"
%restart_python

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")
print(ENV)
 
BKK_TOKEN = dbutils.secrets.get("bkk_project", "bkk_api_key")


# COMMAND ----------

# DBTITLE 1,GTFS-RT poller config
# GTFS-RT pollers - configuration and landing volume
# BKK: feeds update ~every 10s, do not poll faster than every 5s
dbutils.widgets.text("poll_interval_sec", "15")     # VehiclePositions (~250 KB / snapshot)
dbutils.widgets.text("tu_interval_sec", "60")       # TripUpdates (~6 MB / snapshot)
dbutils.widgets.text("alerts_interval_sec", "60")   # Alerts (~70 KB / snapshot, changes rarely)
dbutils.widgets.text("run_minutes", "0")            # 0 = fetch each feed once (dev); >0 = keep polling this long

RUN_MINUTES = float(dbutils.widgets.get("run_minutes"))

CATALOG = f"bkk_{ENV}"
SCHEMA = "bronze"
VOLUME = "raw_gtfs_rt"
RT_BASE_URL = "https://go.bkk.hu/api/query/v1/ws/gtfs-rt/full"

FEEDS = {
    "vehicle_positions": {"url": f"{RT_BASE_URL}/VehiclePositions.pb", "interval": max(5, int(dbutils.widgets.get("poll_interval_sec")))},
    "trip_updates":      {"url": f"{RT_BASE_URL}/TripUpdates.pb",      "interval": max(5, int(dbutils.widgets.get("tu_interval_sec")))},
    "alerts":            {"url": f"{RT_BASE_URL}/Alerts.pb",           "interval": max(5, int(dbutils.widgets.get("alerts_interval_sec")))},
}

spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`{VOLUME}`")
VOLUME_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

def landing_root(feed):
    return f"{VOLUME_ROOT}/{feed}"

def checkpoint_path(feed):
    return f"{VOLUME_ROOT}/_checkpoints/{feed}_bronze"

for feed, cfg in FEEDS.items():
    print(f"{feed:18} every {cfg['interval']:>3}s -> {landing_root(feed)}")
print(f"Run: {RUN_MINUTES} min")

# COMMAND ----------

# DBTITLE 1,Poll GTFS-RT feeds to volume
import os, time, hashlib, requests
from datetime import datetime, timezone

session = requests.Session()

def fetch_feed(url: str) -> bytes:
    r = session.get(url, params={"key": BKK_TOKEN}, timeout=60)
    r.raise_for_status()
    return r.content

def land_snapshot(feed: str, payload: bytes, fetched_at: datetime) -> str:
    # date-partitioned folder, UTC timestamp in file name
    day_dir = f"{landing_root(feed)}/date={fetched_at:%Y-%m-%d}"
    os.makedirs(day_dir, exist_ok=True)
    name = f"{feed}_{fetched_at:%Y%m%dT%H%M%S}{fetched_at.microsecond // 1000:03d}Z.pb"
    tmp_path = f"{day_dir}/.{name}.tmp"   # hidden name so Auto Loader ignores partial files
    final_path = f"{day_dir}/{name}"
    with open(tmp_path, "wb") as f:
        f.write(payload)
    os.replace(tmp_path, final_path)
    return final_path

deadline = time.monotonic() + RUN_MINUTES * 60
state = {f: {"next_due": 0.0, "last_hash": None, "landed": 0, "unchanged": 0, "errors": 0} for f in FEEDS}

first_pass = True
while first_pass or time.monotonic() < deadline:   # always at least one pass
    first_pass = False
    for feed, cfg in FEEDS.items():
        s = state[feed]
        if time.monotonic() < s["next_due"]:
            continue
        s["next_due"] = time.monotonic() + cfg["interval"]
        fetched_at = datetime.now(timezone.utc)
        try:
            payload = fetch_feed(cfg["url"])
            h = hashlib.sha256(payload).hexdigest()
            if h == s["last_hash"]:
                s["unchanged"] += 1          # feed not refreshed yet, skip duplicate
            else:
                path = land_snapshot(feed, payload, fetched_at)
                s["last_hash"] = h
                s["landed"] += 1
                print(f"{fetched_at:%H:%M:%S} landed {len(payload):>10,} bytes -> {os.path.basename(path)}")
        except requests.HTTPError as e:
            s["errors"] += 1
            code = e.response.status_code if e.response is not None else None
            print(f"{fetched_at:%H:%M:%S} {feed} HTTP error {code}: {e}")
            if code == 429:
                s["next_due"] = time.monotonic() + 60   # back off on rate limiting
        except Exception as e:
            s["errors"] += 1
            print(f"{fetched_at:%H:%M:%S} {feed} error: {e}")
    if time.monotonic() >= deadline:
        break
    next_due = min(s["next_due"] for s in state.values())
    time.sleep(max(0, min(next_due, deadline) - time.monotonic()))

print("Poller finished:", {f: {k: s[k] for k in ("landed", "unchanged", "errors")} for f, s in state.items()})

# COMMAND ----------

# DBTITLE 1,Check landed files
# Sanity check: landed snapshot files for today, per feed
from datetime import datetime, timezone
today = f"date={datetime.now(timezone.utc):%Y-%m-%d}"
rows = []
for feed in FEEDS:
    try:
        files = [f for f in dbutils.fs.ls(f"{landing_root(feed)}/{today}") if f.name.endswith(".pb")]
    except Exception:
        files = []
    rows.append((feed, len(files), sum(f.size for f in files), max((f.name for f in files), default=None)))
display(spark.createDataFrame(rows, "feed string, files_today long, bytes_today long, latest_file string"))

# COMMAND ----------

# DBTITLE 1,Bronze load helper (Auto Loader)
# Shared Auto Loader helper: raw .pb snapshots of one feed -> bronze Delta table (incremental, exactly-once per file)
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType, DoubleType

def nullable_ints(pdf, cols):
    return pdf.astype({c: "Int64" for c in cols})

def load_feed_to_bronze(feed, table, decode_fn, decoded_schema, transform):
    raw = (spark.readStream.format("cloudFiles")
           .option("cloudFiles.format", "binaryFile")
           .option("pathGlobFilter", "*.pb")
           .load(landing_root(feed))
           .select("path", "content"))
    bronze = (transform(raw.mapInPandas(decode_fn, schema=decoded_schema))
              .withColumn("ingested_at", F.current_timestamp()))
    q = (bronze.writeStream
         .option("checkpointLocation", checkpoint_path(feed))
         .trigger(availableNow=True)
         .toTable(table))
    q.awaitTermination()
    print(f"{table}: batches processed", [(p["batchId"], p["numInputRows"]) for p in q.recentProgress])

# COMMAND ----------

# DBTITLE 1,Bronze: vehicle_positions
# VehiclePositions .pb snapshots -> bronze.vehicle_positions (one row per vehicle per snapshot)
VP_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`vehicle_positions`"

decoded_schema = StructType([
    StructField("source_file", StringType()),
    StructField("feed_ts_epoch", LongType()),
    StructField("entity_id", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("vehicle_label", StringType()),
    StructField("license_plate", StringType()),
    StructField("trip_id", StringType()),
    StructField("route_id", StringType()),
    StructField("direction_id", IntegerType()),
    StructField("trip_start_date", StringType()),
    StructField("trip_start_time", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("bearing", DoubleType()),
    StructField("speed_mps", DoubleType()),
    StructField("current_stop_sequence", LongType()),
    StructField("stop_id", StringType()),
    StructField("current_status", StringType()),
    StructField("congestion_level", StringType()),
    StructField("occupancy_status", StringType()),
    StructField("position_ts_epoch", LongType()),
])
INT_COLS = ["feed_ts_epoch", "direction_id", "current_stop_sequence", "position_ts_epoch"]

def decode_vehicle_positions(batches):
    from google.transit import gtfs_realtime_pb2 as rt
    VP = rt.VehiclePosition

    def opt(msg, field):
        return getattr(msg, field) if msg.HasField(field) else None

    for pdf in batches:
        rows = []
        for path, content in zip(pdf["path"], pdf["content"]):
            feed = rt.FeedMessage()
            feed.ParseFromString(bytes(content))
            feed_ts = opt(feed.header, "timestamp")
            for e in feed.entity:
                if not e.HasField("vehicle"):
                    continue
                v, t, d, p = e.vehicle, e.vehicle.trip, e.vehicle.vehicle, e.vehicle.position
                has_pos = v.HasField("position")
                rows.append({
                    "source_file": path,
                    "feed_ts_epoch": feed_ts,
                    "entity_id": e.id,
                    "vehicle_id": opt(d, "id"),
                    "vehicle_label": opt(d, "label"),
                    "license_plate": opt(d, "license_plate"),
                    "trip_id": opt(t, "trip_id"),
                    "route_id": opt(t, "route_id"),
                    "direction_id": opt(t, "direction_id"),
                    "trip_start_date": opt(t, "start_date"),
                    "trip_start_time": opt(t, "start_time"),
                    "latitude": p.latitude if has_pos else None,
                    "longitude": p.longitude if has_pos else None,
                    "bearing": opt(p, "bearing") if has_pos else None,
                    "speed_mps": opt(p, "speed") if has_pos else None,
                    "current_stop_sequence": opt(v, "current_stop_sequence"),
                    "stop_id": opt(v, "stop_id"),
                    "current_status": VP.VehicleStopStatus.Name(v.current_status) if v.HasField("current_status") else None,
                    "congestion_level": VP.CongestionLevel.Name(v.congestion_level) if v.HasField("congestion_level") else None,
                    "occupancy_status": VP.OccupancyStatus.Name(v.occupancy_status) if v.HasField("occupancy_status") else None,
                    "position_ts_epoch": opt(v, "timestamp"),
                })
        yield nullable_ints(pd.DataFrame(rows, columns=decoded_schema.fieldNames()), INT_COLS)

load_feed_to_bronze(
    feed="vehicle_positions", table=VP_TABLE,
    decode_fn=decode_vehicle_positions, decoded_schema=decoded_schema,
    transform=lambda df: (df
        .withColumn("feed_timestamp", F.timestamp_seconds("feed_ts_epoch"))
        .withColumn("position_timestamp", F.timestamp_seconds("position_ts_epoch"))
        .withColumn("feed_date", F.to_date(F.from_utc_timestamp("feed_timestamp", "Europe/Budapest")))
        .drop("feed_ts_epoch", "position_ts_epoch")))

# COMMAND ----------

# DBTITLE 1,Bronze: trip_updates
# TripUpdates .pb snapshots -> bronze.trip_updates (one row per trip per snapshot, stop_time_updates nested)
# Note: the feed also carries Shape entities (detour shapes) - they are skipped here.
TU_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`trip_updates`"

tu_schema = StructType([
    StructField("source_file", StringType()),
    StructField("feed_ts_epoch", LongType()),
    StructField("entity_id", StringType()),
    StructField("trip_id", StringType()),
    StructField("route_id", StringType()),
    StructField("direction_id", IntegerType()),
    StructField("trip_start_date", StringType()),
    StructField("trip_start_time", StringType()),
    StructField("trip_schedule_relationship", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("vehicle_label", StringType()),
    StructField("license_plate", StringType()),
    StructField("delay_sec", IntegerType()),
    StructField("tu_ts_epoch", LongType()),
    StructField("stop_time_updates_json", StringType()),
])
TU_INT_COLS = ["feed_ts_epoch", "direction_id", "delay_sec", "tu_ts_epoch"]
STU_SCHEMA = ("array<struct<stop_sequence:int, stop_id:string, "
              "arrival_time:long, arrival_delay:int, arrival_uncertainty:int, "
              "departure_time:long, departure_delay:int, departure_uncertainty:int, "
              "schedule_relationship:string>>")

def decode_trip_updates(batches):
    import json
    from google.transit import gtfs_realtime_pb2 as rt
    TD, STU = rt.TripDescriptor, rt.TripUpdate.StopTimeUpdate

    def opt(msg, field):
        return getattr(msg, field) if msg.HasField(field) else None

    def event(stu, name):
        if not stu.HasField(name):
            return None, None, None
        e = getattr(stu, name)
        return opt(e, "time"), opt(e, "delay"), opt(e, "uncertainty")

    for pdf in batches:
        rows = []
        for path, content in zip(pdf["path"], pdf["content"]):
            feed = rt.FeedMessage()
            feed.ParseFromString(bytes(content))
            feed_ts = opt(feed.header, "timestamp")
            for e in feed.entity:
                if not e.HasField("trip_update"):
                    continue
                tu, t, d = e.trip_update, e.trip_update.trip, e.trip_update.vehicle
                stus = []
                for s in tu.stop_time_update:
                    at, ad, au = event(s, "arrival")
                    dt, dd, du = event(s, "departure")
                    stus.append({
                        "stop_sequence": opt(s, "stop_sequence"), "stop_id": opt(s, "stop_id"),
                        "arrival_time": at, "arrival_delay": ad, "arrival_uncertainty": au,
                        "departure_time": dt, "departure_delay": dd, "departure_uncertainty": du,
                        "schedule_relationship": STU.ScheduleRelationship.Name(s.schedule_relationship)
                                                 if s.HasField("schedule_relationship") else None,
                    })
                rows.append({
                    "source_file": path,
                    "feed_ts_epoch": feed_ts,
                    "entity_id": e.id,
                    "trip_id": opt(t, "trip_id"),
                    "route_id": opt(t, "route_id"),
                    "direction_id": opt(t, "direction_id"),
                    "trip_start_date": opt(t, "start_date"),
                    "trip_start_time": opt(t, "start_time"),
                    "trip_schedule_relationship": TD.ScheduleRelationship.Name(t.schedule_relationship)
                                                  if t.HasField("schedule_relationship") else None,
                    "vehicle_id": opt(d, "id"),
                    "vehicle_label": opt(d, "label"),
                    "license_plate": opt(d, "license_plate"),
                    "delay_sec": opt(tu, "delay"),
                    "tu_ts_epoch": opt(tu, "timestamp"),
                    "stop_time_updates_json": json.dumps(stus),
                })
        yield nullable_ints(pd.DataFrame(rows, columns=tu_schema.fieldNames()), TU_INT_COLS)

load_feed_to_bronze(
    feed="trip_updates", table=TU_TABLE,
    decode_fn=decode_trip_updates, decoded_schema=tu_schema,
    transform=lambda df: (df
        .withColumn("stop_time_updates", F.from_json("stop_time_updates_json", STU_SCHEMA))
        .withColumn("stop_time_update_count", F.size("stop_time_updates"))
        .withColumn("feed_timestamp", F.timestamp_seconds("feed_ts_epoch"))
        .withColumn("trip_update_timestamp", F.timestamp_seconds("tu_ts_epoch"))
        .withColumn("feed_date", F.to_date(F.from_utc_timestamp("feed_timestamp", "Europe/Budapest")))
        .drop("stop_time_updates_json", "feed_ts_epoch", "tu_ts_epoch")))

# COMMAND ----------

# DBTITLE 1,Bronze: alerts
# Alerts .pb snapshots -> bronze.alerts (one row per alert per snapshot)
ALERTS_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`alerts`"

alerts_schema = StructType([
    StructField("source_file", StringType()),
    StructField("feed_ts_epoch", LongType()),
    StructField("alert_id", StringType()),
    StructField("cause", StringType()),
    StructField("effect", StringType()),
    StructField("severity_level", StringType()),
    StructField("active_periods_json", StringType()),
    StructField("informed_entities_json", StringType()),
    StructField("header_text_json", StringType()),
    StructField("description_text_json", StringType()),
    StructField("url_json", StringType()),
])
ACTIVE_PERIODS_SCHEMA = "array<struct<start:long, end:long>>"
INFORMED_ENTITIES_SCHEMA = ("array<struct<agency_id:string, route_id:string, route_type:int, "
                            "direction_id:int, stop_id:string, trip_id:string>>")
TRANSLATION_SCHEMA = "map<string,string>"   # language -> text

def decode_alerts(batches):
    import json
    from google.transit import gtfs_realtime_pb2 as rt
    A = rt.Alert

    def opt(msg, field):
        return getattr(msg, field) if msg.HasField(field) else None

    def translations(alert, field):
        if not alert.HasField(field):
            return None
        return json.dumps({(t.language or "und"): t.text for t in getattr(alert, field).translation}, ensure_ascii=False)

    for pdf in batches:
        rows = []
        for path, content in zip(pdf["path"], pdf["content"]):
            feed = rt.FeedMessage()
            feed.ParseFromString(bytes(content))
            feed_ts = opt(feed.header, "timestamp")
            for e in feed.entity:
                if not e.HasField("alert"):
                    continue
                a = e.alert
                rows.append({
                    "source_file": path,
                    "feed_ts_epoch": feed_ts,
                    "alert_id": e.id,
                    "cause": A.Cause.Name(a.cause) if a.HasField("cause") else None,
                    "effect": A.Effect.Name(a.effect) if a.HasField("effect") else None,
                    "severity_level": A.SeverityLevel.Name(a.severity_level) if a.HasField("severity_level") else None,
                    "active_periods_json": json.dumps([{"start": opt(p, "start"), "end": opt(p, "end")} for p in a.active_period]),
                    "informed_entities_json": json.dumps([{
                        "agency_id": opt(ie, "agency_id"), "route_id": opt(ie, "route_id"),
                        "route_type": opt(ie, "route_type"), "direction_id": opt(ie, "direction_id"),
                        "stop_id": opt(ie, "stop_id"),
                        "trip_id": opt(ie.trip, "trip_id") if ie.HasField("trip") else None,
                    } for ie in a.informed_entity]),
                    "header_text_json": translations(a, "header_text"),
                    "description_text_json": translations(a, "description_text"),
                    "url_json": translations(a, "url"),
                })
        yield nullable_ints(pd.DataFrame(rows, columns=alerts_schema.fieldNames()), ["feed_ts_epoch"])

load_feed_to_bronze(
    feed="alerts", table=ALERTS_TABLE,
    decode_fn=decode_alerts, decoded_schema=alerts_schema,
    transform=lambda df: (df
        .withColumn("active_periods", F.transform(F.from_json("active_periods_json", ACTIVE_PERIODS_SCHEMA),
                    lambda p: F.struct(F.timestamp_seconds(p["start"]).alias("start"), F.timestamp_seconds(p["end"]).alias("end"))))
        .withColumn("informed_entities", F.from_json("informed_entities_json", INFORMED_ENTITIES_SCHEMA))
        .withColumn("header_text", F.from_json("header_text_json", TRANSLATION_SCHEMA))
        .withColumn("description_text", F.from_json("description_text_json", TRANSLATION_SCHEMA))
        .withColumn("url", F.from_json("url_json", TRANSLATION_SCHEMA))
        .withColumn("feed_timestamp", F.timestamp_seconds("feed_ts_epoch"))
        .withColumn("feed_date", F.to_date(F.from_utc_timestamp("feed_timestamp", "Europe/Budapest")))
        .drop("active_periods_json", "informed_entities_json", "header_text_json",
              "description_text_json", "url_json", "feed_ts_epoch")))

# COMMAND ----------

# DBTITLE 1,Validate bronze GTFS-RT tables
checks = [(VP_TABLE, "vehicle_id"), (TU_TABLE, "trip_id"), (ALERTS_TABLE, "alert_id")]
display(spark.sql(" UNION ALL ".join(f"""
  SELECT '{t}' AS table_name, count(*) AS rows, count(DISTINCT source_file) AS snapshots,
         count(DISTINCT {k}) AS distinct_keys, sum(CASE WHEN {k} IS NULL THEN 1 ELSE 0 END) AS null_keys,
         min(feed_timestamp) AS first_feed, max(feed_timestamp) AS last_feed
  FROM {t}""" for t, k in checks)))
display(spark.table(VP_TABLE).limit(5))
display(spark.table(TU_TABLE).limit(5))
display(spark.table(ALERTS_TABLE).limit(5))

# COMMAND ----------

# DBTITLE 1,Static GTFS section
# MAGIC %md
# MAGIC ## Static GTFS (daily batch)
# MAGIC Downloads `budapest_gtfs.zip` (updated every few days), keeps each version in the `raw_gtfs_static` volume, and fully reloads every GTFS file into `bronze.gtfs_<file>` (all columns as strings). Skips the load when the published version is already loaded.

# COMMAND ----------

# DBTITLE 1,Load static GTFS into bronze
import os, zipfile, requests
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pyspark.sql import functions as F

STATIC_URL = "https://go.bkk.hu/api/static/v1/public-gtfs/budapest_gtfs.zip"
STATIC_VOLUME = "raw_gtfs_static"
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`{STATIC_VOLUME}`")
STATIC_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{STATIC_VOLUME}"

# version = publish time of the zip (Last-Modified header)
head = requests.head(STATIC_URL, timeout=60, allow_redirects=True)
head.raise_for_status()
last_modified = head.headers.get("last-modified")
published_at = parsedate_to_datetime(last_modified) if last_modified else datetime.now(timezone.utc)
GTFS_VERSION = published_at.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

version_dir = f"{STATIC_ROOT}/version={GTFS_VERSION}"
zip_path = f"{version_dir}/budapest_gtfs.zip"
extract_dir = f"{version_dir}/extracted"
marker = f"{version_dir}/_LOADED"

if os.path.exists(marker):
    print(f"GTFS version {GTFS_VERSION} already loaded - skipping")
else:
    os.makedirs(version_dir, exist_ok=True)
    if not os.path.exists(zip_path):
        tmp = f"{version_dir}/.budapest_gtfs.zip.tmp"
        with requests.get(STATIC_URL, stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(tmp, "wb") as f:
                for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                    f.write(chunk)
        os.replace(tmp, zip_path)
    print(f"Zip: {zip_path} ({os.path.getsize(zip_path):,} bytes)")

    with zipfile.ZipFile(zip_path) as z:
        txt_files = [n for n in z.namelist() if n.endswith(".txt")]
        z.extractall(extract_dir, members=txt_files)

    for name in sorted(txt_files):
        gtfs_name = os.path.splitext(os.path.basename(name))[0]
        table = f"`{CATALOG}`.`{SCHEMA}`.`gtfs_{gtfs_name}`"
        df = (spark.read
              .option("header", True)
              .option("inferSchema", False)     # bronze: keep everything as string
              .option("escape", '"')            # GTFS escapes quotes by doubling them
              .csv(f"{extract_dir}/{name}"))
        df = df.toDF(*[c.replace("\ufeff", "").strip() for c in df.columns])   # strip BOM from header
        (df.withColumn("gtfs_version", F.lit(GTFS_VERSION))
           .withColumn("ingested_at", F.current_timestamp())
           .write.mode("overwrite").option("overwriteSchema", True)
           .saveAsTable(table))
        print(f"{table}: {spark.table(table).count():,} rows")

    with open(marker, "w") as f:
        f.write(datetime.now(timezone.utc).isoformat())
    print(f"GTFS version {GTFS_VERSION} loaded")