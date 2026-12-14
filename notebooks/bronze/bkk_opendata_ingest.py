# Databricks notebook source
# MAGIC %md
# MAGIC # BKK OpenData → Bronze betöltés
# MAGIC
# MAGIC Forrás: https://opendata.bkk.hu/data-sources (licenc: CC BY 4.0, *„Adatforrás: BKK Zrt., CC BY 4.0”*)
# MAGIC
# MAGIC | Forrás | Formátum | Kulcs kell? | Frissülés | Betöltés módja itt |
# MAGIC |---|---|---|---|---|
# MAGIC | Statikus GTFS (`budapest_gtfs.zip`) | zip, benne CSV (`.txt`) fájlok | nem | pár naponta | **batch**: letöltés → Volume → `bronze.gtfs_*` táblák, csak ha változott az ETag |
# MAGIC | GTFS-realtime (`VehiclePositions`, `TripUpdates`, `Alerts`) | protobuf (`.pb`) | igen (`key` query param) | ~10 mp | **streaming**: poller → Volume landing → Auto Loader → `bronze.gtfs_rt_*` táblák |
# MAGIC | FUTÁR REST API | JSON (OpenAPI: `/docs/futar-openapi.yaml`) | igen | on-demand | itt nincs bekötve, alkalmazás jellegű lekérdezésekre való (pl. egy megálló indulásai) |
# MAGIC
# MAGIC **Realtime működés:** a BKK nem push-ol (nincs Kafka/websocket), csak lekérhető (`pull`) végpontot ad, ezért a stream két részből áll:
# MAGIC 1. **Poller**: `poll_interval_sec`-enként letölti a 3 feedet, és a nyers `.pb` fájlokat a landing Volume-ba írja (ha a tartalom nem változott, nem írja ki újra).
# MAGIC 2. **Auto Loader** (`cloudFiles`, `binaryFile`): felveszi az új fájlokat, `from_protobuf`-fal dekódolja, és entity-szinten appendeli a bronze táblába.
# MAGIC
# MAGIC `trigger` widget:
# MAGIC - `availableNow`: előbb lefut a poller `poll_minutes` percig, utána az Auto Loader egyszer feldolgozza a beérkezett fájlokat. Ez megy **serverlessen** is, és ütemezett jobként (pl. 5 percenként) ez az ajánlott.
# MAGIC - `processingTime`: az Auto Loader stream folyamatosan fut (30 mp-es micro-batch-ek), miközben a poller dolgozik. Csak **klasszikus clusteren** működik, serverless nem támogatja.
# MAGIC
# MAGIC **Előfeltételek:**
# MAGIC - `bkk_project` / `bkk_api_key` secret (lásd `bootstrap/token_config.py`), az API kulcs a https://opendata.bkk.hu/keys oldalon igényelhető.
# MAGIC - Jog a `bkk_<env>.bronze` sémán Volume létrehozására és írására (`CREATE VOLUME`, `READ VOLUME`, `WRITE VOLUME`). Az `init_catalogs.py` ezeket jelenleg nem adja meg.
# MAGIC - DBR 14.3+ vagy serverless (`from_protobuf` a `binaryDescriptorSet` paraméterrel).

# COMMAND ----------

# MAGIC %pip install gtfs-realtime-bindings==2.2.0 --no-deps

# COMMAND ----------

# A 2.2.0 verzió protobuf-verzióellenőrzés nélküli (builder-alapú) gencode-ot tartalmaz, és a --no-deps miatt
# nem cseréli le a runtime protobuf csomagját (a 3.x protobuf>=7.34-et húzna be, ami összeakadhat a Spark Connecttel).
# A csomagból csak a protobuf descriptor kell, a tényleges dekódolást a Spark natív from_protobuf függvénye végzi.

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
dbutils.widgets.dropdown("source", "all", ["all", "static_gtfs", "realtime"])
dbutils.widgets.dropdown("trigger", "availableNow", ["availableNow", "processingTime"])
dbutils.widgets.text("poll_minutes", "5")
dbutils.widgets.text("poll_interval_sec", "30")
dbutils.widgets.dropdown("force_static", "false", ["false", "true"])

ENV = dbutils.widgets.get("env")
SOURCE = dbutils.widgets.get("source")
TRIGGER = dbutils.widgets.get("trigger")
POLL_MINUTES = float(dbutils.widgets.get("poll_minutes"))
POLL_INTERVAL_SEC = max(float(dbutils.widgets.get("poll_interval_sec")), 5.0)  # a BKK 5 mp-nél sűrűbb lekérést nem javasol
FORCE_STATIC = dbutils.widgets.get("force_static") == "true"

print(f"env={ENV} source={SOURCE} trigger={TRIGGER} poll_minutes={POLL_MINUTES} poll_interval_sec={POLL_INTERVAL_SEC} force_static={FORCE_STATIC}")

# COMMAND ----------

import datetime as dt
import hashlib
import os
import shutil
import tempfile
import time
import zipfile

import requests
from pyspark.sql import functions as F
from pyspark.sql.protobuf.functions import from_protobuf

CATALOG = f"bkk_{ENV}"
SCHEMA = "bronze"
VOLUME = "landing"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

BASE_URL = "https://go.bkk.hu"
STATIC_GTFS_URL = f"{BASE_URL}/api/static/v1/public-gtfs/budapest_gtfs.zip"
RT_URL = f"{BASE_URL}/api/query/v1/ws/gtfs-rt/full/{{endpoint}}.pb"

# bronze tábla utótag -> BKK végpont neve
RT_FEEDS = {
    "vehicle_positions": "VehiclePositions",
    "trip_updates": "TripUpdates",
    "alerts": "Alerts",
}

SECRET_SCOPE = "bkk_project"
SECRET_KEY = "bkk_api_key"


def fq(table: str) -> str:
    return f"`{CATALOG}`.`{SCHEMA}`.`{table}`"


try:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`{VOLUME}`")
except Exception as e:
    raise RuntimeError(
        f"Nem sikerült létrehozni a {CATALOG}.{SCHEMA}.{VOLUME} Volume-ot. "
        f"Kell CREATE VOLUME jog a sémán (és READ/WRITE VOLUME az íráshoz), "
        f"vagy kérd meg a katalógus tulajdonosát, hogy hozza létre. Eredeti hiba: {e}"
    ) from e

print(f"Landing Volume: {LANDING}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Statikus GTFS: batch
# MAGIC A zip kb. 70 MB, pár naponta frissül. `HEAD` kéréssel lekérjük az ETag-et, és ha megegyezik az utoljára betöltöttel, nem töltünk újra (kivéve `force_static=true`).
# MAGIC Minden `.txt` egy `bronze.gtfs_<fájlnév>` táblába kerül, minden oszlop string marad (a típusozás a silver réteg dolga).
# MAGIC A táblákat minden betöltéskor felülírjuk (a `stop_times` több millió sor, nem érdemes snapshotonként appendelni); a korábbi verziók Delta time travellel elérhetők.

# COMMAND ----------

STATIC_LOG_TABLE = "gtfs_static_load_log"


def last_loaded_etag():
    if not spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.{STATIC_LOG_TABLE}"):
        return None
    row = spark.table(fq(STATIC_LOG_TABLE)).orderBy(F.col("loaded_at").desc()).select("etag").first()
    return row.etag if row else None


def ingest_static_gtfs(force: bool = False):
    head = requests.head(STATIC_GTFS_URL, timeout=30, allow_redirects=True)
    head.raise_for_status()
    etag = head.headers.get("ETag", "").strip('"')
    last_modified = head.headers.get("Last-Modified")
    print(f"Statikus GTFS: ETag={etag}, Last-Modified={last_modified}")

    if not force and etag and etag == last_loaded_etag():
        print("Nem változott az utolsó betöltés óta, kihagyva. (force_static=true kényszeríti)")
        return

    load_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    load_dir = f"{LANDING}/gtfs_static/{load_id}"
    os.makedirs(load_dir, exist_ok=True)

    # A zipet a lokális diskre töltjük le (gyorsabb a kicsomagolás), onnan kerül a Volume-ba.
    with tempfile.TemporaryDirectory() as tmp:
        local_zip = os.path.join(tmp, "budapest_gtfs.zip")
        with requests.get(STATIC_GTFS_URL, stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(local_zip, "wb") as f:
                for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                    f.write(chunk)
        shutil.copy(local_zip, f"{load_dir}/budapest_gtfs.zip")  # nyers archívum
        with zipfile.ZipFile(local_zip) as zf:
            members = sorted(n for n in zf.namelist() if n.endswith(".txt"))
            for name in members:
                zf.extract(name, load_dir)
    print(f"Kicsomagolva ide: {load_dir} ({len(members)} fájl)")

    loaded = []
    for name in members:
        table = "gtfs_" + os.path.splitext(os.path.basename(name))[0]
        df = (
            spark.read.option("header", True)
            .option("inferSchema", False)
            .option("encoding", "UTF-8")
            .csv(f"{load_dir}/{name}")
            .select("*", F.col("_metadata.file_path").alias("_source_file"))
        )
        # UTF-8 BOM és szóközök eltávolítása az oszlopnevekből
        df = df.toDF(*[c.replace("﻿", "").strip() for c in df.columns])
        df = (
            df.withColumn("_load_id", F.lit(load_id))
            .withColumn("_feed_etag", F.lit(etag))
            .withColumn("_ingest_ts", F.current_timestamp())
        )
        df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(fq(table))
        cnt = spark.table(fq(table)).count()
        loaded.append(table)
        print(f"  ✅ {CATALOG}.{SCHEMA}.{table}: {cnt:,} sor")

    log_df = spark.createDataFrame(
        [(load_id, etag, last_modified, ",".join(loaded))],
        "load_id string, etag string, last_modified string, tables string",
    ).withColumn("loaded_at", F.current_timestamp())
    log_df.write.mode("append").saveAsTable(fq(STATIC_LOG_TABLE))
    print(f"\n🎯 Statikus GTFS betöltve: load_id={load_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. GTFS-realtime: poller + Auto Loader stream
# MAGIC Landing szerkezet: `/Volumes/bkk_<env>/bronze/landing/gtfs_rt/<feed>/<YYYY-MM-DD>/<feed>_<UTC időbélyeg>.pb`
# MAGIC
# MAGIC Bronze táblák (`gtfs_rt_vehicle_positions`, `gtfs_rt_trip_updates`, `gtfs_rt_alerts`): egy sor = egy feed entity, a teljes `entity` struct-tal, plusz a feed header időbélyege és a forrásfájl.
# MAGIC A BKK saját protobuf kiterjesztéseit (`gtfs-realtime-realcity.proto`, pl. `vehicle_model`, `door_open`) a standard descriptor nem dekódolja, ezek a bronze táblában nem jelennek meg.
# MAGIC
# MAGIC ⚠️ A nyers `.pb` fájlok a Volume-ban maradnak. 30 mp-es pollozásnál ez naponta több GB lehet (főleg a `TripUpdates`), érdemes retenciót beállítani.

# COMMAND ----------

from google.protobuf import descriptor_pb2
from google.transit import gtfs_realtime_pb2

# FileDescriptorSet a from_protobuf-nak (a GTFS-rt proto nem importál más fájlt, így egy elem elég)
_fds = descriptor_pb2.FileDescriptorSet()
_fds.file.add().MergeFromString(gtfs_realtime_pb2.DESCRIPTOR.serialized_pb)
GTFS_RT_DESCRIPTOR = _fds.SerializeToString()
FEED_MESSAGE = "transit_realtime.FeedMessage"


def poll_realtime(minutes: float, interval_sec: float):
    """Lekéri a 3 GTFS-rt feedet interval_sec-enként, és a változott tartalmat .pb fájlként a landingre írja."""
    api_key = dbutils.secrets.get(SECRET_SCOPE, SECRET_KEY)
    session = requests.Session()
    last_digest = {}
    written = {feed: 0 for feed in RT_FEEDS}
    deadline = time.time() + minutes * 60

    while time.time() < deadline:
        cycle_start = time.time()
        for feed, endpoint in RT_FEEDS.items():
            try:
                resp = session.get(RT_URL.format(endpoint=endpoint), params={"key": api_key}, timeout=20)
            except requests.RequestException as e:
                # Az URL-t és a kivétel szövegét szándékosan nem írjuk ki, mert benne van az API kulcs.
                print(f"[{feed}] hálózati hiba: {type(e).__name__}")
                continue
            if resp.status_code in (401, 403):
                raise RuntimeError(f"[{feed}] HTTP {resp.status_code}: érvénytelen vagy nem aktivált API kulcs ({SECRET_SCOPE}/{SECRET_KEY}).")
            if resp.status_code != 200:
                print(f"[{feed}] HTTP {resp.status_code}, kihagyva")
                continue

            digest = hashlib.sha1(resp.content).hexdigest()
            if last_digest.get(feed) == digest:
                continue  # nem frissült a feed az előző lekérés óta
            last_digest[feed] = digest

            now = dt.datetime.now(dt.timezone.utc)
            target_dir = f"{LANDING}/gtfs_rt/{feed}/{now:%Y-%m-%d}"
            os.makedirs(target_dir, exist_ok=True)
            # A Volume FUSE a fájlt a lezáráskor tölti fel a storage-ba, így az Auto Loader nem lát félkész fájlt.
            with open(f"{target_dir}/{feed}_{now:%Y%m%dT%H%M%S%f}.pb", "wb") as f:
                f.write(resp.content)
            written[feed] += 1

        time.sleep(max(0.0, interval_sec - (time.time() - cycle_start)))

    print(f"Poller vége, kiírt fájlok: {written}")


def start_rt_stream(feed: str, trigger: str):
    """Auto Loader stream: landing/<feed>/**/*.pb -> bronze.gtfs_rt_<feed>"""
    source_path = f"{LANDING}/gtfs_rt/{feed}"
    checkpoint = f"{LANDING}/_checkpoints/gtfs_rt_{feed}"
    os.makedirs(source_path, exist_ok=True)

    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.pb")
        .load(source_path)
        .select(
            F.col("path").alias("_source_file"),
            F.col("modificationTime").alias("_file_modification_ts"),
            from_protobuf(F.col("content"), FEED_MESSAGE, binaryDescriptorSet=GTFS_RT_DESCRIPTOR).alias("feed"),
        )
        .select(
            "_source_file",
            "_file_modification_ts",
            F.col("feed.header.gtfs_realtime_version").alias("gtfs_realtime_version"),
            F.timestamp_seconds(F.col("feed.header.timestamp")).alias("feed_ts"),
            F.explode_outer("feed.entity").alias("entity"),
        )
        .withColumn("_ingest_ts", F.current_timestamp())
    )

    writer = (
        df.writeStream.queryName(f"bronze_gtfs_rt_{feed}")
        .option("checkpointLocation", checkpoint)
        .option("mergeSchema", True)
    )
    writer = writer.trigger(availableNow=True) if trigger == "availableNow" else writer.trigger(processingTime="30 seconds")
    return writer.toTable(f"{CATALOG}.{SCHEMA}.gtfs_rt_{feed}")


def ingest_realtime(trigger: str):
    if trigger == "processingTime":
        # Klasszikus cluster: a streamek a háttérben futnak, amíg a poller dolgozik.
        queries = [start_rt_stream(feed, trigger) for feed in RT_FEEDS]
        try:
            poll_realtime(POLL_MINUTES, POLL_INTERVAL_SEC)
        finally:
            for q in queries:
                q.processAllAvailable()
                q.stop()
    else:
        # Serverless / ütemezett job: előbb begyűjtünk, aztán egyben feldolgozzuk.
        poll_realtime(POLL_MINUTES, POLL_INTERVAL_SEC)
        for feed in RT_FEEDS:
            start_rt_stream(feed, trigger).awaitTermination()

    for feed in RT_FEEDS:
        cnt = spark.table(fq(f"gtfs_rt_{feed}")).count()
        print(f"  ✅ {CATALOG}.{SCHEMA}.gtfs_rt_{feed}: {cnt:,} sor összesen")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Futtatás

# COMMAND ----------

if SOURCE in ("all", "static_gtfs"):
    ingest_static_gtfs(force=FORCE_STATIC)

if SOURCE in ("all", "realtime"):
    ingest_realtime(TRIGGER)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gyors ellenőrzés: a legfrissebb járműpozíciók

# COMMAND ----------

if spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.gtfs_rt_vehicle_positions"):
    latest = spark.table(fq("gtfs_rt_vehicle_positions")).agg(F.max("feed_ts")).first()[0]
    display(
        spark.table(fq("gtfs_rt_vehicle_positions"))
        .where(F.col("feed_ts") == latest)
        .select(
            "feed_ts",
            F.col("entity.vehicle.vehicle.id").alias("vehicle_id"),
            F.col("entity.vehicle.vehicle.label").alias("label"),
            F.col("entity.vehicle.trip.route_id").alias("route_id"),
            F.col("entity.vehicle.trip.trip_id").alias("trip_id"),
            F.col("entity.vehicle.position.latitude").alias("lat"),
            F.col("entity.vehicle.position.longitude").alias("lon"),
            F.col("entity.vehicle.current_status").alias("status"),
            F.timestamp_seconds(F.col("entity.vehicle.timestamp")).alias("vehicle_ts"),
        )
    )
