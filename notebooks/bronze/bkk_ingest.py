# Databricks notebook source
# DBTITLE 1,Függőségek
# MAGIC %pip install -q gtfs-realtime-bindings "protobuf>=6.31.1,<7"

# COMMAND ----------

# DBTITLE 1,Konfiguráció
dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")
print(ENV)

BKK_TOKEN = dbutils.secrets.get("bkk_project", "bkk_api_key")

# Cél katalógus / séma (az init_catalogs notebook hozza létre)
CATALOG = f"bkk_{ENV}"
SCHEMA = "bronze"

# Landing zone (UC Volume) a letöltött nyers fájloknak + streaming checkpointok
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`landing`")
LANDING_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
STATIC_DIR = f"{LANDING_DIR}/gtfs_static"
RT_DIR = f"{LANDING_DIR}/gtfs_rt"
CHECKPOINT_DIR = f"{LANDING_DIR}/_checkpoints"
print(f"Cél: {CATALOG}.{SCHEMA} | landing: {LANDING_DIR}")

# COMMAND ----------

# DBTITLE 1,Segédfüggvények
import io, json, os, uuid, zipfile, requests
from datetime import datetime, timezone
from pyspark.sql import functions as F
from google.transit import gtfs_realtime_pb2
from google.protobuf.json_format import MessageToDict

GTFS_STATIC_URL = "https://go.bkk.hu/api/static/v1/public-gtfs/budapest_gtfs.zip"
GTFS_RT_URL = "https://go.bkk.hu/api/query/v1/ws/gtfs-rt/full/{feed}.pb"


# ---------- Statikus GTFS (batch -> Delta) ----------
def download_static_gtfs():
    """Letölti a budapest_gtfs.zip-et és kicsomagolja a landing Volume-ba."""
    r = requests.get(GTFS_STATIC_URL, timeout=300)
    r.raise_for_status()
    os.makedirs(STATIC_DIR, exist_ok=True)
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        z.extractall(STATIC_DIR)
        return z.namelist()


def load_gtfs_table(file_name, table_name=None):
    """Egy GTFS txt fájl betöltése Delta táblába (teljes felülírás, minden oszlop string)."""
    table_name = table_name or f"gtfs_{file_name.removesuffix('.txt')}"
    target = f"`{CATALOG}`.`{SCHEMA}`.`{table_name}`"
    df = spark.read.option("header", True).option("inferSchema", False).csv(f"{STATIC_DIR}/{file_name}")
    df = df.toDF(*[c.lstrip("\ufeff").strip() for c in df.columns])  # BOM eltávolítása a fejlécből
    df = (df.withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp()))
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(target)
    print(f"{target}: {spark.table(target).count():,} sor")


# ---------- GTFS-Realtime (streaming -> Delta) ----------
RT_SCHEMA = "feed_timestamp LONG, fetched_at STRING, entity_id STRING, entity STRING"

def land_gtfs_rt(feed):
    """Egy GTFS-RT snapshot lekérése (.pb), dekódolása és JSON-lines fájlként a landing Volume-ba írása."""
    r = requests.get(GTFS_RT_URL.format(feed=feed), params={"key": BKK_TOKEN}, timeout=60)
    r.raise_for_status()
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.ParseFromString(r.content)
    fetched_at = datetime.now(timezone.utc)
    lines = [
        json.dumps({
            "feed_timestamp": msg.header.timestamp,
            "fetched_at": fetched_at.isoformat(),
            "entity_id": e.id,
            "entity": json.dumps(MessageToDict(e), ensure_ascii=False),  # ékezetek UTF-8-ként, nem \uXXXX escape-ként
        }, ensure_ascii=False)
        for e in msg.entity
    ]
    out_dir = f"{RT_DIR}/{feed}"
    os.makedirs(out_dir, exist_ok=True)
    path = f"{out_dir}/{fetched_at:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:8]}.json"
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print(f"{feed}: {len(lines):,} entitás -> {path}")


def stream_gtfs_rt(feed, table_name):
    """Auto Loader stream a landing mappából a bronze Delta táblába (inkrementális, checkpointolt)."""
    target = f"`{CATALOG}`.`{SCHEMA}`.`{table_name}`"
    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("encoding", "UTF-8")
        .schema(RT_SCHEMA)
        .load(f"{RT_DIR}/{feed}")
        .withColumn("feed_timestamp", F.timestamp_seconds("feed_timestamp"))
        .withColumn("fetched_at", F.to_timestamp("fetched_at"))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .writeStream
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/{table_name}")
        .trigger(availableNow=True)  # serverlessen csak ez támogatott
        .toTable(target)
    )
    query.awaitTermination()
    print(f"{target}: {spark.table(target).count():,} sor összesen")

# COMMAND ----------

# DBTITLE 1,Statikus GTFS leírás
# MAGIC %md
# MAGIC ## Statikus GTFS (batch -> Delta)
# MAGIC A `budapest_gtfs.zip` menetrendi adat napi/heti frissítésű snapshot, ezért batch-ben töltjük: minden fájl külön Delta táblába kerül teljes felülírással (`bronze.gtfs_<fájlnév>`).

# COMMAND ----------

# DBTITLE 1,GTFS zip letöltése
files = download_static_gtfs()
print(files)

# COMMAND ----------

# DBTITLE 1,gtfs_agency
load_gtfs_table("agency.txt")

# COMMAND ----------

# DBTITLE 1,gtfs_feed_info
load_gtfs_table("feed_info.txt")

# COMMAND ----------

# DBTITLE 1,gtfs_routes
load_gtfs_table("routes.txt")

# COMMAND ----------

# DBTITLE 1,gtfs_stops
load_gtfs_table("stops.txt")

# COMMAND ----------

# DBTITLE 1,gtfs_trips
load_gtfs_table("trips.txt")

# COMMAND ----------

# DBTITLE 1,gtfs_stop_times
load_gtfs_table("stop_times.txt")

# COMMAND ----------

# DBTITLE 1,gtfs_shapes
load_gtfs_table("shapes.txt")

# COMMAND ----------

# DBTITLE 1,gtfs_calendar_dates
load_gtfs_table("calendar_dates.txt")

# COMMAND ----------

# DBTITLE 1,gtfs_pathways
load_gtfs_table("pathways.txt")

# COMMAND ----------

# DBTITLE 1,gtfs_translations
load_gtfs_table("translations.txt")

# COMMAND ----------

# DBTITLE 1,GTFS-Realtime leírás
# MAGIC %md
# MAGIC ## GTFS-Realtime (streaming -> Delta)
# MAGIC Minden cella: (1) lekéri az aktuális `.pb` snapshotot és JSON-ként a landing Volume-ba írja, (2) Auto Loader streammel inkrementálisan hozzáfűzi a bronze Delta táblához (checkpoint miatt minden fájl pontosan egyszer kerül be).
# MAGIC
# MAGIC * Serverlessen csak `availableNow` trigger támogatott, ezért a folyamatos töltéshez ütemezd a notebookot Jobként (pl. percenként vagy continuous módban).
# MAGIC * A BKK 10 mp-enként frissít, 5 mp-nél sűrűbben ne kérdezd le.
# MAGIC * Az `entity` oszlop a teljes nyers GTFS-RT entitás JSON-ban; a kibontás a silver rétegben történik.

# COMMAND ----------

# DBTITLE 1,gtfs_rt_vehicle_positions
land_gtfs_rt("VehiclePositions")
stream_gtfs_rt("VehiclePositions", "gtfs_rt_vehicle_positions")

# COMMAND ----------

# DBTITLE 1,gtfs_rt_trip_updates
land_gtfs_rt("TripUpdates")
stream_gtfs_rt("TripUpdates", "gtfs_rt_trip_updates")

# COMMAND ----------

# DBTITLE 1,gtfs_rt_alerts
land_gtfs_rt("Alerts")
stream_gtfs_rt("Alerts", "gtfs_rt_alerts")