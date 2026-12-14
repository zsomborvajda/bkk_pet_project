# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: static GTFS timetable (batch)
# MAGIC Downloads `budapest_gtfs.zip` (BKK refreshes it every few days), keeps every version in the landing volume,
# MAGIC and loads each `.txt` file into its own bronze Delta table `gtfs_<file>` with all columns as strings.
# MAGIC Schedule: once a day. A version that was already loaded is skipped unless `force` = true.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import os
import shutil
import tempfile
import zipfile
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests
from pyspark.sql import functions as F

dbutils.widgets.dropdown("force", "false", ["false", "true"])
FORCE = dbutils.widgets.get("force") == "true"

# COMMAND ----------

# DBTITLE 1,Find the published version
head = requests.head(GTFS_STATIC_URL, timeout=60)
head.raise_for_status()
last_modified = parsedate_to_datetime(head.headers["Last-Modified"]).astimezone(timezone.utc)
VERSION = f"{last_modified:%Y%m%dT%H%M%SZ}"
VERSION_DIR = f"{STATIC_LANDING}/version={VERSION}"
print(f"Published version: {VERSION} ({int(head.headers.get('Content-Length', 0)) / 1e6:.0f} MB)")


def already_loaded(version: str) -> bool:
    if not os.path.exists(f"{STATIC_LANDING}/version={version}/_SUCCESS"):
        return False
    if not spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.gtfs_feed_info"):
        return False
    loaded = spark.table(table("gtfs_feed_info")).select(F.max("_gtfs_version")).first()[0]
    return loaded == version


SKIP = already_loaded(VERSION) and not FORCE
if SKIP:
    print("This version is already loaded - nothing to do (set force=true to reload).")

# COMMAND ----------

# DBTITLE 1,Download and extract to the landing volume
GTFS_FILES = []
if not SKIP:
    work = tempfile.mkdtemp()
    zip_path = os.path.join(work, "budapest_gtfs.zip")
    with requests.get(GTFS_STATIC_URL, stream=True, timeout=300) as r:
        r.raise_for_status()
        with open(zip_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=8 << 20):
                f.write(chunk)

    extract_dir = os.path.join(work, "extracted")
    with zipfile.ZipFile(zip_path) as z:
        z.extractall(extract_dir)

    os.makedirs(VERSION_DIR, exist_ok=True)
    shutil.copy(zip_path, f"{VERSION_DIR}/budapest_gtfs.zip")
    for name in sorted(os.listdir(extract_dir)):
        if name.endswith(".txt"):
            shutil.copy(os.path.join(extract_dir, name), f"{VERSION_DIR}/{name}")
            GTFS_FILES.append(name)
    shutil.rmtree(work, ignore_errors=True)
    print(f"Landed {len(GTFS_FILES)} files in {VERSION_DIR}: {GTFS_FILES}")

# COMMAND ----------

# DBTITLE 1,Load each file into a bronze Delta table
ingested_at = datetime.now(timezone.utc)

for name in GTFS_FILES:
    tbl = "gtfs_" + name[:-len(".txt")]
    df = (spark.read
          .option("header", True)
          .option("inferSchema", False)      # bronze keeps the source text; types are set in silver
          .option("quote", '"')
          .option("escape", '"')             # GTFS/RFC 4180 doubles quotes inside quoted fields
          .option("encoding", "UTF-8")
          .csv(f"{VERSION_DIR}/{name}"))
    df = df.toDF(*[c.lstrip("﻿").strip() for c in df.columns])   # drop a UTF-8 BOM from the header
    (df.withColumn("_gtfs_version", F.lit(VERSION))
       .withColumn("_source_file", F.lit(f"{VERSION_DIR}/{name}"))
       .withColumn("_ingested_at", F.lit(ingested_at))
       .write.mode("overwrite")
       .option("overwriteSchema", True)
       .saveAsTable(table(tbl)))
    print(f"{table(tbl)}: {spark.table(table(tbl)).count():,} rows")

if GTFS_FILES:
    # marker written last: a version only counts as loaded once every table is written
    open(f"{VERSION_DIR}/_SUCCESS", "w").close()

# COMMAND ----------

# DBTITLE 1,Check
display(spark.sql(f"SHOW TABLES IN `{CATALOG}`.`{SCHEMA}` LIKE 'gtfs_*'"))
if spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.gtfs_feed_info"):
    display(spark.table(table("gtfs_feed_info")))
