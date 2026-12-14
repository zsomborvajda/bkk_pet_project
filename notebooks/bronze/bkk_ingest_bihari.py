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

# DBTITLE 1,VehiclePositions poller config
# VehiclePositions poller - configuration and landing volume
dbutils.widgets.text("poll_interval_sec", "15")   # BKK: feed updates ~10s, do not poll faster than 5s
dbutils.widgets.text("run_minutes", "2")          # how long this poller run lasts

POLL_INTERVAL_SEC = max(5, int(dbutils.widgets.get("poll_interval_sec")))
RUN_MINUTES = float(dbutils.widgets.get("run_minutes"))

CATALOG = f"bkk_{ENV}"
SCHEMA = "bronze"
VOLUME = "raw_gtfs_rt"
FEED = "vehicle_positions"
VP_URL = "https://go.bkk.hu/api/query/v1/ws/gtfs-rt/full/VehiclePositions.pb"

spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`{VOLUME}`")
LANDING_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{FEED}"
print(f"Landing path: {LANDING_ROOT} | interval: {POLL_INTERVAL_SEC}s | run: {RUN_MINUTES} min")

# COMMAND ----------

# DBTITLE 1,Poll VehiclePositions to volume
import os, time, hashlib, requests
from datetime import datetime, timezone

session = requests.Session()

def fetch_vehicle_positions():
    r = session.get(VP_URL, params={"key": BKK_TOKEN}, timeout=30)
    r.raise_for_status()
    return r.content

def land_snapshot(payload: bytes, fetched_at: datetime) -> str:
    # date-partitioned folder, UTC timestamp in file name
    day_dir = f"{LANDING_ROOT}/date={fetched_at:%Y-%m-%d}"
    os.makedirs(day_dir, exist_ok=True)
    name = f"{FEED}_{fetched_at:%Y%m%dT%H%M%S}{fetched_at.microsecond // 1000:03d}Z.pb"
    tmp_path = f"{day_dir}/.{name}.tmp"   # hidden name so Auto Loader ignores partial files
    final_path = f"{day_dir}/{name}"
    with open(tmp_path, "wb") as f:
        f.write(payload)
    os.replace(tmp_path, final_path)
    return final_path

deadline = time.monotonic() + RUN_MINUTES * 60
last_hash, stats = None, {"landed": 0, "unchanged": 0, "errors": 0}

while time.monotonic() < deadline:
    started = time.monotonic()
    fetched_at = datetime.now(timezone.utc)
    try:
        payload = fetch_vehicle_positions()
        h = hashlib.sha256(payload).hexdigest()
        if h == last_hash:
            stats["unchanged"] += 1          # feed not refreshed yet, skip duplicate
        else:
            path = land_snapshot(payload, fetched_at)
            last_hash = h
            stats["landed"] += 1
            print(f"{fetched_at:%H:%M:%S} landed {len(payload):,} bytes -> {os.path.basename(path)}")
    except requests.HTTPError as e:
        stats["errors"] += 1
        code = e.response.status_code if e.response is not None else None
        print(f"{fetched_at:%H:%M:%S} HTTP error {code}: {e}")
        if code == 429:
            time.sleep(60)                  # back off on rate limiting
    except Exception as e:
        stats["errors"] += 1
        print(f"{fetched_at:%H:%M:%S} error: {e}")
    time.sleep(max(0, POLL_INTERVAL_SEC - (time.monotonic() - started)))

print("Poller finished:", stats)

# COMMAND ----------

# DBTITLE 1,Check landed files
# Sanity check: landed snapshot files for today
from datetime import datetime, timezone
today_dir = f"{LANDING_ROOT}/date={datetime.now(timezone.utc):%Y-%m-%d}"
files = sorted(f for f in dbutils.fs.ls(today_dir) if f.name.endswith(".pb"))
print(f"{len(files)} files in {today_dir}")
display(spark.createDataFrame([(f.name, f.size) for f in files[-10:]], "file string, bytes long"))

# COMMAND ----------

# DBTITLE 1,Decode snapshots into bronze Delta table
# Auto Loader: raw VehiclePositions .pb snapshots -> bronze Delta table (incremental, exactly-once per file)
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType, DoubleType

VP_TABLE = f"`{CATALOG}`.`{SCHEMA}`.`vehicle_positions`"
CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/_checkpoints/{FEED}_bronze"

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
        out = pd.DataFrame(rows, columns=decoded_schema.fieldNames())
        yield out.astype({c: "Int64" for c in INT_COLS})   # nullable ints

raw = (spark.readStream.format("cloudFiles")
       .option("cloudFiles.format", "binaryFile")
       .option("pathGlobFilter", "*.pb")
       .load(LANDING_ROOT)
       .select("path", "content"))

bronze = (raw.mapInPandas(decode_vehicle_positions, schema=decoded_schema)
          .withColumn("feed_timestamp", F.timestamp_seconds("feed_ts_epoch"))
          .withColumn("position_timestamp", F.timestamp_seconds("position_ts_epoch"))
          .withColumn("feed_date", F.to_date(F.from_utc_timestamp("feed_timestamp", "Europe/Budapest")))
          .withColumn("ingested_at", F.current_timestamp())
          .drop("feed_ts_epoch", "position_ts_epoch"))

q = (bronze.writeStream
     .option("checkpointLocation", CHECKPOINT)
     .trigger(availableNow=True)
     .toTable(VP_TABLE))
q.awaitTermination()
print("Batches processed:", [(p["batchId"], p["numInputRows"]) for p in q.recentProgress])

# COMMAND ----------

# DBTITLE 1,Validate bronze table
display(spark.sql(f"""
  SELECT count(*) AS rows, count(DISTINCT source_file) AS snapshots, count(DISTINCT vehicle_id) AS vehicles,
         min(feed_timestamp) AS first_feed, max(feed_timestamp) AS last_feed,
         sum(CASE WHEN latitude IS NULL THEN 1 ELSE 0 END) AS missing_position
  FROM {VP_TABLE}
"""))
display(spark.table(VP_TABLE).limit(10))