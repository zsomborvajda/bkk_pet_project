# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: load GTFS-realtime snapshots into Delta
# MAGIC Auto Loader picks up the `.pb` files written by `gtfs_rt_poll` (each file exactly once) and writes one row per
# MAGIC feed entity to `vehicle_positions`, `trip_updates` and `alerts`. The full entity is kept as JSON in `entity_json`,
# MAGIC including BKK's realcity extension fields (keys like `[realcity.vehicle]`), so nothing from the source is lost.
# MAGIC
# MAGIC `mode` = `availableNow`: load what has landed, then stop (schedule it, e.g. every 5-15 min).
# MAGIC `mode` = `continuous`: keep running and load new files every 30 s.

# COMMAND ----------

# MAGIC %pip install -q gtfs-realtime-bindings "protobuf>=6.31.1,<7"
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DateType, LongType, StringType,
                               StructField, StructType)

dbutils.widgets.dropdown("mode", "availableNow", ["availableNow", "continuous"])
MODE = dbutils.widgets.get("mode")

# COMMAND ----------

# DBTITLE 1,Decoder (standard GTFS-realtime + BKK realcity extension)
def register_realcity():
    """Register gtfs-realtime-realcity.proto (https://opendata.bkk.hu/docs/gtfs-realtime-realcity.proto)
    in the default protobuf pool, so parsing fills in the extension fields. Safe to call repeatedly."""
    from google.protobuf import descriptor_pb2, descriptor_pool
    from google.transit import gtfs_realtime_pb2  # noqa: F401  registers gtfs-realtime.proto first

    pool = descriptor_pool.Default()
    try:
        pool.FindFileByName("gtfs-realtime-realcity.proto")
        return
    except KeyError:
        pass

    F_ = descriptor_pb2.FieldDescriptorProto
    O, R, REP = F_.LABEL_OPTIONAL, F_.LABEL_REQUIRED, F_.LABEL_REPEATED
    fd = descriptor_pb2.FileDescriptorProto(
        name="gtfs-realtime-realcity.proto", package="realcity", syntax="proto2",
        dependency=["gtfs-realtime.proto"])

    def message(name, fields):
        m = fd.message_type.add(name=name)
        for fname, number, ftype, label, type_name in fields:
            f = m.field.add(name=fname, number=number, type=ftype, label=label)
            if type_name:
                f.type_name = type_name
        return m

    message("VehicleDescriptor", [
        ("vehicle_model", 1, F_.TYPE_STRING, O, None),
        ("deviated", 2, F_.TYPE_BOOL, O, None),
        ("vehicle_type", 3, F_.TYPE_INT32, O, None),
        ("door_open", 4, F_.TYPE_BOOL, O, None),
        ("stop_distance", 5, F_.TYPE_INT32, O, None)])
    message("StopTimeUpdate", [
        ("scheduled_arrival", 1, F_.TYPE_MESSAGE, O, ".transit_realtime.TripUpdate.StopTimeEvent"),
        ("scheduled_departure", 2, F_.TYPE_MESSAGE, O, ".transit_realtime.TripUpdate.StopTimeEvent")])
    route_detail = message("RouteDetail", [
        ("route_id", 1, F_.TYPE_STRING, R, None),
        ("header_text", 2, F_.TYPE_MESSAGE, O, ".transit_realtime.TranslatedString"),
        ("cause", 3, F_.TYPE_ENUM, O, ".transit_realtime.Alert.Cause"),
        ("effect", 4, F_.TYPE_ENUM, O, ".transit_realtime.Alert.Effect"),
        ("effect_type", 5, F_.TYPE_ENUM, O, ".realcity.RouteDetail.EffectType")])
    effect_type = route_detail.enum_type.add(name="EffectType")
    effect_type.value.add(name="NO_SERVICE", number=1)
    effect_type.value.add(name="WARNING", number=2)
    message("Alert", [
        ("startText", 1, F_.TYPE_MESSAGE, O, ".transit_realtime.TranslatedString"),
        ("endText", 2, F_.TYPE_MESSAGE, O, ".transit_realtime.TranslatedString"),
        ("modifiedTime", 3, F_.TYPE_UINT64, O, None),
        ("route", 4, F_.TYPE_MESSAGE, REP, ".realcity.RouteDetail")])
    for name, extendee, type_name in [
            ("vehicle", ".transit_realtime.VehicleDescriptor", ".realcity.VehicleDescriptor"),
            ("stop_time_update", ".transit_realtime.TripUpdate.StopTimeUpdate", ".realcity.StopTimeUpdate"),
            ("alert", ".transit_realtime.Alert", ".realcity.Alert")]:
        fd.extension.add(name=name, number=1006, type=F_.TYPE_MESSAGE, label=O,
                         type_name=type_name, extendee=extendee)
    pool.Add(fd)


DECODED_SCHEMA = StructType([
    StructField("feed_ts_epoch", LongType()),
    StructField("feed_date", DateType()),            # Budapest local date of the snapshot
    StructField("gtfs_realtime_version", StringType()),
    StructField("entity_id", StringType()),
    StructField("is_deleted", BooleanType()),
    StructField("entity_json", StringType()),
    StructField("source_file", StringType()),
])


def decode_snapshots(batches):
    import json
    from datetime import datetime
    from zoneinfo import ZoneInfo

    import pandas as pd
    from google.protobuf import json_format
    from google.transit import gtfs_realtime_pb2 as rt

    register_realcity()
    budapest = ZoneInfo("Europe/Budapest")

    # One output batch per snapshot: a TripUpdates snapshot is ~6 MB of protobuf and much more as JSON,
    # so rows are never collected for more than one file at a time.
    for pdf in batches:
        for path, content in zip(pdf["path"], pdf["content"]):
            rows = []
            feed = rt.FeedMessage()
            feed.ParseFromString(bytes(content))
            ts = feed.header.timestamp
            day = datetime.fromtimestamp(ts, budapest).date()
            for entity in feed.entity:
                rows.append((
                    ts, day, feed.header.gtfs_realtime_version, entity.id,
                    entity.is_deleted if entity.HasField("is_deleted") else None,
                    json.dumps(json_format.MessageToDict(entity, preserving_proto_field_name=True),
                               ensure_ascii=False, separators=(",", ":")),
                    path,
                ))
            yield pd.DataFrame(rows, columns=DECODED_SCHEMA.fieldNames())

# COMMAND ----------

# DBTITLE 1,Start one Auto Loader stream per feed
queries = []
for feed in RT_FEEDS:
    raw = (spark.readStream.format("cloudFiles")
           .option("cloudFiles.format", "binaryFile")
           .option("cloudFiles.maxFilesPerTrigger", 200)
           .option("pathGlobFilter", "*.pb")
           .load(f"{RT_LANDING}/{feed}")
           .select("path", "content"))

    bronze = (raw.mapInPandas(decode_snapshots, schema=DECODED_SCHEMA)
              .withColumn("feed_timestamp", F.timestamp_seconds("feed_ts_epoch"))
              .withColumn("_ingested_at", F.current_timestamp())
              .select("feed_timestamp", "feed_date", "entity_id", "is_deleted", "entity_json",
                      "gtfs_realtime_version", "source_file", "_ingested_at"))

    writer = (bronze.writeStream
              .queryName(f"bronze_{feed}")
              .option("checkpointLocation", f"{CHECKPOINTS}/bronze_{feed}"))
    writer = writer.trigger(availableNow=True) if MODE == "availableNow" else writer.trigger(processingTime="30 seconds")
    queries.append(writer.toTable(table(feed)))
    print(f"started {feed} -> {table(feed)} ({MODE})")

for q in queries:
    q.awaitTermination()

# COMMAND ----------

# DBTITLE 1,Check
for feed in RT_FEEDS:
    print(feed)
    display(spark.sql(f"""
      SELECT count(*) AS rows, count(DISTINCT feed_timestamp) AS snapshots, count(DISTINCT entity_id) AS entities,
             min(feed_timestamp) AS first_snapshot, max(feed_timestamp) AS last_snapshot
      FROM {table(feed)}"""))
