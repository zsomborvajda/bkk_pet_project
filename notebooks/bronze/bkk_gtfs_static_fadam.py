# Databricks notebook source
# MAGIC %md
# MAGIC # Statikus GTFS (menetrend) → bronze
# MAGIC
# MAGIC Letölti a BKK statikus GTFS csomagját (`budapest_gtfs.zip`, néhány naponta frissül), elmenti a landing
# MAGIC Volume-ba, és a benne lévő CSV fájlokat változtatás nélkül (minden oszlop STRING) bronze táblákba tölti:
# MAGIC `bkk_<env>.bronze.gtfs_static_<fájlnév>`.
# MAGIC
# MAGIC A táblák mindig csak az **aktuális** menetrendet tartalmazzák (felülírás). A korábbi zip fájlok a
# MAGIC Volume-ban megmaradnak: `/Volumes/bkk_<env>/bronze/landing/gtfs_static/<időbélyeg>/budapest_gtfs.zip`.
# MAGIC Ha a `feed_version` nem változott a legutóbbi betöltés óta, nem tölt be újra (kivéve `force=true`).

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
dbutils.widgets.dropdown("force", "false", ["false", "true"])

ENV = dbutils.widgets.get("env")
FORCE = dbutils.widgets.get("force") == "true"

CATALOG = f"bkk_{ENV}"
LANDING = f"/Volumes/{CATALOG}/bronze/landing/gtfs_static"
GTFS_URL = "https://go.bkk.hu/api/static/v1/public-gtfs/budapest_gtfs.zip"
# A pathways.txt és translations.txt fájlokat egyelőre nem töltjük be.
FILES = ["agency", "feed_info", "routes", "stops", "trips", "stop_times", "calendar_dates", "shapes"]

spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`bronze`.`landing`")
print(f"env={ENV}  landing={LANDING}  force={FORCE}")

# COMMAND ----------

import csv
import json
import os
import shutil
import zipfile
from datetime import datetime, timezone

import requests

run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
run_dir = f"{LANDING}/{run_ts}"
extract_dir = f"{run_dir}/extracted"
zip_path = f"{run_dir}/budapest_gtfs.zip"
os.makedirs(extract_dir, exist_ok=True)

with requests.get(GTFS_URL, stream=True, timeout=300) as resp:
    resp.raise_for_status()
    with open(zip_path, "wb") as f:
        for chunk in resp.iter_content(chunk_size=8 * 1024 * 1024):
            f.write(chunk)

with zipfile.ZipFile(zip_path) as zf:
    missing = [n for n in FILES if f"{n}.txt" not in zf.namelist()]
    if missing:
        raise ValueError(f"Hiányzó fájlok a GTFS zipben: {missing}")
    for name in FILES:
        zf.extract(f"{name}.txt", extract_dir)

with open(f"{extract_dir}/feed_info.txt", encoding="utf-8-sig") as f:
    FEED_VERSION = next(csv.DictReader(f))["feed_version"]
print(f"Letöltve: {zip_path}  feed_version={FEED_VERSION}")

# COMMAND ----------

feed_info_table = f"`{CATALOG}`.`bronze`.`gtfs_static_feed_info`"
if not FORCE and spark.catalog.tableExists(feed_info_table.replace("`", "")):
    loaded = spark.table(feed_info_table).select("feed_version").first()
    if loaded and loaded["feed_version"] == FEED_VERSION:
        shutil.rmtree(run_dir)
        dbutils.notebook.exit(json.dumps({"status": "unchanged", "feed_version": FEED_VERSION}))

# COMMAND ----------

from pyspark.sql import functions as F

counts = {}
for name in FILES:
    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("escape", '"')
        .csv(f"{extract_dir}/{name}.txt")
    )
    df = df.toDF(*[c.lstrip("﻿").strip() for c in df.columns])
    df = df.withColumn("_feed_version", F.lit(FEED_VERSION)).withColumn("_loaded_at", F.current_timestamp())
    target = f"`{CATALOG}`.`bronze`.`gtfs_static_{name}`"
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(target)
    counts[name] = spark.table(target).count()
    print(f"{target}: {counts[name]} sor")

# A kicsomagolt CSV-kre már nincs szükség, a zip megmarad.
shutil.rmtree(extract_dir)
dbutils.notebook.exit(json.dumps({"status": "loaded", "feed_version": FEED_VERSION, "rows": counts}))
