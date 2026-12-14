# Databricks notebook source
# DBTITLE 1,Install GTFS-Realtime bindings
# MAGIC %pip install -q gtfs-realtime-bindings

# COMMAND ----------

# DBTITLE 1,Restart Python after pip install
dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")
print(ENV)
 
BKK_TOKEN = dbutils.secrets.get("bkk_project", "bkk_api_key")

# COMMAND ----------

# DBTITLE 1,Config: catalog, volume, endpoints
CATALOG = f"bkk_{ENV}"
SCHEMA = "bronze"
VOLUME = "raw"

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
CHECKPOINT_ROOT = f"{VOLUME_PATH}/_checkpoints"
GTFS_STATIC_DIR = f"{VOLUME_PATH}/gtfs_static"

# GTFS-Realtime feeds (protobuf), API key a 'key' query paraméterben
GTFS_RT_BASE = "https://go.bkk.hu/api/query/v1/ws/gtfs-rt/full"
GTFS_RT_FEEDS = {
    "VehiclePositions": f"{GTFS_RT_BASE}/VehiclePositions.pb",
    "TripUpdates": f"{GTFS_RT_BASE}/TripUpdates.pb",
    "Alerts": f"{GTFS_RT_BASE}/Alerts.pb",
}

# Statikus GTFS (menetrend) zip
GTFS_STATIC_URL = "https://go.bkk.hu/api/static/v1/public-gtfs/budapest_gtfs.zip"

def tbl(name: str) -> str:
    return f"{CATALOG}.{SCHEMA}.{name}"

# COMMAND ----------

# DBTITLE 1,Realtime section header
# MAGIC %md
# MAGIC ## GTFS-Realtime → streaming Delta táblák
# MAGIC Egyedi PySpark streaming data source (`bkk_gtfs_rt`): minden micro-batch letölti az aktuális feed snapshotot, és entitásonként egy sort ír (nyers JSON) a bronze táblába.
# MAGIC
# MAGIC Serverless compute-on csak `availableNow` trigger támogatott, ezért egy futás = egy snapshot. Folyamatos ("real-time") betöltéshez ütemezd a notebookot Jobként (pl. percenként vagy continuous jobként), vagy classic clusteren használj `processingTime` triggert.

# COMMAND ----------

# DBTITLE 1,Define GTFS-RT streaming data source
from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition


class GtfsRtPartition(InputPartition):
    def __init__(self, ts_ms: int):
        self.ts_ms = ts_ms


class GtfsRtStreamReader(DataSourceStreamReader):
    def __init__(self, options):
        self.url = options["url"]
        self.api_key = options["api_key"]
        self.feed = options["feed"]

    def initialOffset(self):
        return {"ts_ms": 0}

    def latestOffset(self):
        import time
        return {"ts_ms": int(time.time() * 1000)}

    def partitions(self, start, end):
        # egy feed = egy snapshot = egy partíció
        return [GtfsRtPartition(end["ts_ms"])]

    def commit(self, end):
        pass

    def read(self, partition):
        import json
        import requests
        from datetime import datetime, timezone
        from google.transit import gtfs_realtime_pb2
        from google.protobuf.json_format import MessageToDict

        resp = requests.get(self.url, params={"key": self.api_key}, timeout=60)
        resp.raise_for_status()

        msg = gtfs_realtime_pb2.FeedMessage()
        msg.ParseFromString(resp.content)

        feed_ts = (
            datetime.fromtimestamp(msg.header.timestamp, tz=timezone.utc)
            if msg.header.timestamp else None
        )
        polled_at = datetime.fromtimestamp(partition.ts_ms / 1000, tz=timezone.utc)

        for e in msg.entity:
            yield (
                self.feed,
                feed_ts,
                polled_at,
                msg.header.gtfs_realtime_version,
                e.id,
                json.dumps(MessageToDict(e, preserving_proto_field_name=True)),
            )


class GtfsRtDataSource(DataSource):
    @classmethod
    def name(cls):
        return "bkk_gtfs_rt"

    def schema(self):
        return ("feed STRING, feed_timestamp TIMESTAMP, polled_at TIMESTAMP, "
                "gtfs_realtime_version STRING, entity_id STRING, entity_json STRING")

    def streamReader(self, schema):
        return GtfsRtStreamReader(self.options)


spark.dataSource.register(GtfsRtDataSource)

# COMMAND ----------

# DBTITLE 1,Streaming write helper
from pyspark.sql import functions as F


def ingest_gtfs_rt(feed: str, table_name: str, timeout_s: int = 300):
    df = (
        spark.readStream.format("bkk_gtfs_rt")
        .option("feed", feed)
        .option("url", GTFS_RT_FEEDS[feed])
        .option("api_key", BKK_TOKEN)
        .load()
        .withColumn("_ingested_at", F.current_timestamp())
    )
    query = (
        df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/{table_name}")
        .trigger(availableNow=True)
        .toTable(tbl(table_name))
    )
    finished = query.awaitTermination(timeout_s)
    if not finished:
        print(f"{tbl(table_name)}: {timeout_s}s után sem állt le, leállítom. Status: {query.status}")
        query.stop()
    print(f"{tbl(table_name)}: {query.lastProgress['numInputRows'] if query.lastProgress else 0} sor")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_rt_vehicle_positions
ingest_gtfs_rt("VehiclePositions", "gtfs_rt_vehicle_positions")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_rt_trip_updates
ingest_gtfs_rt("TripUpdates", "gtfs_rt_trip_updates")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_rt_alerts
ingest_gtfs_rt("Alerts", "gtfs_rt_alerts")

# COMMAND ----------

# DBTITLE 1,Static GTFS section header
# MAGIC %md
# MAGIC ## Statikus GTFS (batch) → Delta táblák
# MAGIC A `budapest_gtfs.zip` letöltése és kicsomagolása a volume-ba, majd fájlonként külön cellában egy-egy bronze Delta tábla (overwrite, minden oszlop STRING).

# COMMAND ----------

# DBTITLE 1,Download and extract budapest_gtfs.zip
import io
import os
import zipfile
import requests
from datetime import datetime, timezone

run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
GTFS_EXTRACT_DIR = f"{GTFS_STATIC_DIR}/{run_date}"
os.makedirs(GTFS_EXTRACT_DIR, exist_ok=True)

resp = requests.get(GTFS_STATIC_URL, params={"key": BKK_TOKEN}, timeout=300)
resp.raise_for_status()

with zipfile.ZipFile(io.BytesIO(resp.content)) as z:
    z.extractall(GTFS_EXTRACT_DIR)
    GTFS_FILES = sorted(n for n in z.namelist() if n.endswith(".txt"))

print(GTFS_EXTRACT_DIR)
print(GTFS_FILES)

# COMMAND ----------

# DBTITLE 1,Static GTFS load helper
from pyspark.sql import functions as F


def load_gtfs_file(file_stem: str):
    file_name = f"{file_stem}.txt"
    if file_name not in GTFS_FILES:
        print(f"{file_name} nincs a zipben, kihagyva")
        return
    df = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", False)
        .load(f"{GTFS_EXTRACT_DIR}/{file_name}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    target = tbl(f"gtfs_{file_stem}")
    (df.write.format("delta")
       .mode("overwrite")
       .option("overwriteSchema", True)
       .saveAsTable(target))
    print(f"{target}: {spark.table(target).count()} sor")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_agency
load_gtfs_file("agency")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_feed_info
load_gtfs_file("feed_info")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_calendar
load_gtfs_file("calendar")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_calendar_dates
load_gtfs_file("calendar_dates")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_routes
load_gtfs_file("routes")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_trips
load_gtfs_file("trips")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_stops
load_gtfs_file("stops")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_stop_times
load_gtfs_file("stop_times")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_shapes
load_gtfs_file("shapes")

# COMMAND ----------

# DBTITLE 1,Load bronze.gtfs_pathways
load_gtfs_file("pathways")

# COMMAND ----------

# DBTITLE 1,Check for unhandled GTFS files
# A zipben lévő, fent még nem kezelt fájlok – ezekhez adj hozzá külön load_gtfs_file cellát
handled = {"agency", "feed_info", "calendar", "calendar_dates", "routes", "trips",
           "stops", "stop_times", "shapes", "pathways"}
print([f for f in GTFS_FILES if f.removesuffix(".txt") not in handled])