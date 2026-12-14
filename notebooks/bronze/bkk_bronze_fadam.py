# Databricks notebook source
# MAGIC %md
# MAGIC # GTFS-realtime landing → bronze (Auto Loader)
# MAGIC
# MAGIC Auto Loaderrel streamként beolvassa a `bkk_ingest_fadam` poller által mentett `.pb` fájlokat,
# MAGIC és feedenként egy bronze Delta táblába írja őket. **Minden sor egy entitás** (egy jármű,
# MAGIC egy járat vagy egy riasztás) egy adott snapshotból:
# MAGIC
# MAGIC | tábla | forrás | egy sor |
# MAGIC |---|---|---|
# MAGIC | `bkk_<env>.bronze.gtfs_rt_vehicle_positions` | VehiclePositions.pb | egy jármű pozíciója |
# MAGIC | `bkk_<env>.bronze.gtfs_rt_trip_updates` | TripUpdates.pb | egy járat várható menetideje |
# MAGIC | `bkk_<env>.bronze.gtfs_rt_alerts` | Alerts.pb | egy forgalmi hír |
# MAGIC
# MAGIC Az `entity_json` a FeedEntity JSON-ként (a standard `gtfs-realtime.proto` alapján; a realcity
# MAGIC extension mezői ebben nincsenek benne, azok a nyers fájlokban megmaradnak).
# MAGIC Trigger: `availableNow` – feldolgozza az új fájlokat, majd leáll, ezért ütemezett jobból futtatható.

# COMMAND ----------

# MAGIC %pip install gtfs-realtime-bindings

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")

CATALOG = f"bkk_{ENV}"
LANDING = f"/Volumes/{CATALOG}/bronze/landing/gtfs_rt"
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/landing/_checkpoints/gtfs_rt"
FEEDS = ["vehicle_positions", "trip_updates", "alerts"]

print(f"env={ENV}  landing={LANDING}")

# COMMAND ----------

from pyspark.sql import functions as F

PARSED_SCHEMA = """
    feed_timestamp BIGINT,
    gtfs_realtime_version STRING,
    parse_error STRING,
    entities ARRAY<STRUCT<entity_id: STRING, entity_json: STRING>>
"""


def _parse_feed(content):
    from google.protobuf.json_format import MessageToJson
    from google.transit import gtfs_realtime_pb2

    msg = gtfs_realtime_pb2.FeedMessage()
    try:
        msg.ParseFromString(bytes(content))
    except Exception as e:  # hibás fájl: egy sor marad belőle, parse_error kitöltve
        return (None, None, f"{type(e).__name__}: {e}", [])
    entities = [
        (ent.id, MessageToJson(ent, preserving_proto_field_name=True, indent=None))
        for ent in msg.entity
    ]
    return (msg.header.timestamp or None, msg.header.gtfs_realtime_version, None, entities)


# asNondeterministic: ne hívja meg többször a UDF-et soronként a későbbi oszlopkifejezések miatt
parse_feed = F.udf(_parse_feed, PARSED_SCHEMA).asNondeterministic()


def ingest(feed: str):
    target = f"`{CATALOG}`.`bronze`.`gtfs_rt_{feed}`"
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.pb")
        .load(f"{LANDING}/{feed}")
        .filter("length > 0")
        .select(
            F.col("path").alias("source_file"),
            F.col("modificationTime").alias("file_modified_at"),
            parse_feed("content").alias("feed"),
        )
        # explode_outer: a hibás vagy üres snapshot is megmarad egy sorként (entity_id NULL)
        .select(
            F.timestamp_seconds("feed.feed_timestamp").alias("feed_timestamp"),
            F.col("feed.gtfs_realtime_version").alias("gtfs_realtime_version"),
            F.explode_outer("feed.entities").alias("entity"),
            F.col("feed.parse_error").alias("parse_error"),
            "source_file",
            "file_modified_at",
        )
        .select(
            "feed_timestamp",
            F.col("entity.entity_id").alias("entity_id"),
            F.col("entity.entity_json").alias("entity_json"),
            "gtfs_realtime_version",
            "parse_error",
            "source_file",
            "file_modified_at",
            F.current_timestamp().alias("ingested_at"),
        )
    )
    query = (
        df.writeStream.option("checkpointLocation", f"{CHECKPOINTS}/{feed}")
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()
    print(f"{target} kész")


for feed in FEEDS:
    ingest(feed)

# COMMAND ----------

summary = spark.sql(f"""
    SELECT 'vehicle_positions' AS feed, count(DISTINCT source_file) AS snapshots, count(*) AS entity_rows,
           count(parse_error) AS parse_errors, max(feed_timestamp) AS latest
    FROM `{CATALOG}`.bronze.gtfs_rt_vehicle_positions
    UNION ALL
    SELECT 'trip_updates', count(DISTINCT source_file), count(*), count(parse_error), max(feed_timestamp)
    FROM `{CATALOG}`.bronze.gtfs_rt_trip_updates
    UNION ALL
    SELECT 'alerts', count(DISTINCT source_file), count(*), count(parse_error), max(feed_timestamp)
    FROM `{CATALOG}`.bronze.gtfs_rt_alerts
""")
display(summary)
dbutils.notebook.exit(summary.toPandas().to_json(orient="records", date_format="iso"))
