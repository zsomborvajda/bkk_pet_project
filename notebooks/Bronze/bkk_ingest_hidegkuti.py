# Databricks notebook source
# DBTITLE 1,Leírás
# MAGIC %md
# MAGIC # BKK OpenData – Bronze ingest
# MAGIC
# MAGIC Az [opendata.bkk.hu/data-sources](https://opendata.bkk.hu/data-sources) összes adatforrása külön szekcióban: GTFS statikus menetrend, GTFS-Realtime (VehiclePositions, TripUpdates, Alerts) és FUTÁR REST API.
# MAGIC
# MAGIC **Működés:** minden forrás letöltő függvénye közvetlenül Delta táblába fűzi az adatot (`bkk_<env>.bronze.<forrás>`), köztes jsonl/csv fájlok nélkül. A bronze táblák streaming forrásként olvashatók (`spark.readStream.table`).
# MAGIC
# MAGIC **Widgetek:**
# MAGIC * `run_mode = batch` – minden szekció egyszer letölt és a Delta táblába ír (jobból ütemezhető).
# MAGIC * `run_mode = stream` – a szekciók háttér-pollert indítanak (`poll_seconds`), amely folyamatosan a Delta táblába ír; a futás a *Streaming futtatás* szekcióban tart `stream_minutes` ideig.

# COMMAND ----------

# DBTITLE 1,Csomag telepítés
# GTFS-Realtime protobuf dekódoláshoz. Az 1.0.0 kompatibilis a serverless protobuf runtime-mal (az újabb verzió VersionError-t dob).
%pip install -q "gtfs-realtime-bindings==1.0.0"

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")
print(ENV) 
BKK_TOKEN = dbutils.secrets.get("bkk_project", "bkk_api_key")


# COMMAND ----------

# DBTITLE 1,Konfiguráció és közös segédfüggvények
import io, os, json, time, uuid, shutil, zipfile, hashlib, threading
from datetime import datetime, timezone

import requests
from pyspark.sql import functions as F, types as T
from google.transit import gtfs_realtime_pb2
from google.protobuf.json_format import MessageToDict

# ---------- Widgetek ----------
try:
    dbutils.widgets.remove("trigger_mode")   # a közvetlen Delta íráshoz már nem kell
except Exception:
    pass
dbutils.widgets.dropdown("run_mode", "batch", ["batch", "stream"])
dbutils.widgets.text("poll_seconds", "30")
dbutils.widgets.text("stream_minutes", "10")

RUN_MODE = dbutils.widgets.get("run_mode")
POLL_SECONDS = int(dbutils.widgets.get("poll_seconds"))
STREAM_MINUTES = int(dbutils.widgets.get("stream_minutes"))

# ---------- Célhely: minden forrás közvetlenül Delta táblába ír ----------
CATALOG, SCHEMA = f"bkk_{ENV}", "bronze"

SOURCES = {}   # forrás neve -> {fetch, realtime, poll_seconds}
POLLERS = {}   # forrás neve -> threading.Event (leállításhoz)


def utc_now():
    return datetime.now(timezone.utc)


def fq(table):
    return f"{CATALOG}.{SCHEMA}.{table}"


def http_get(url, params=None, with_key=True, timeout=60, retries=3):
    """GET újrapróbálkozással. Az API kulcs nem kerül bele a hibaüzenetbe."""
    query = dict(params or {})
    if with_key:
        query["key"] = BKK_TOKEN
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, params=query, timeout=timeout)
            if r.status_code == 200:
                return r
            last_err = f"HTTP {r.status_code}"
        except requests.RequestException as e:
            last_err = type(e).__name__
        time.sleep(2 * attempt)
    raise RuntimeError(f"Sikertelen letöltés: {url} ({last_err})")


def append_to_bronze(table, rows, schema):
    """Python sorok -> Delta tábla (append, sémabővítés engedélyezve). Nincs köztes fájl."""
    if not rows:
        print(f"  {fq(table)}: nincs új adat")
        return 0
    (spark.createDataFrame(rows, schema)
        .withColumn("_ingested_at", F.current_timestamp())
        .write.mode("append").option("mergeSchema", "true")
        .saveAsTable(fq(table)))
    print(f"  {fq(table)}: +{len(rows)} sor")
    return len(rows)


def read_bronze_stream(table):
    """Streaming olvasás egy bronze Delta táblából (pl. silver réteghez)."""
    return spark.readStream.table(fq(table))


def start_poller(name, fetch_fn, interval):
    """Háttérszál, ami `interval` másodpercenként letölti a forrást és hozzáfűzi a Delta táblához."""
    if name in POLLERS:
        POLLERS[name].set()
    stop = threading.Event()

    def loop():
        while not stop.is_set():
            try:
                fetch_fn()
            except Exception as e:
                print(f"[{name}] poll hiba: {e}")
            stop.wait(interval)

    threading.Thread(target=loop, daemon=True, name=f"poller-{name}").start()
    POLLERS[name] = stop


def register_source(name, fetch_fn, realtime=True, poll_seconds=None):
    """batch (vagy nem realtime forrás): egyszeri letöltés -> Delta.
    stream: háttér-poller `poll_seconds`-onként ír a Delta táblába (lásd 6. szekció)."""
    SOURCES[name] = {"fetch": fetch_fn, "realtime": realtime, "poll_seconds": poll_seconds or POLL_SECONDS}
    if RUN_MODE == "batch" or not realtime:
        print(f"[{name}] letöltés -> Delta")
        fetch_fn()
    else:
        start_poller(name, fetch_fn, SOURCES[name]["poll_seconds"])
        print(f"[{name}] stream mód: poller fut ({SOURCES[name]['poll_seconds']} s)")


def show_table_stats(tables):
    """Sorszám + utolsó írás által hozzáadott sorok (Delta history alapján)."""
    for t in tables:
        total = spark.table(fq(t)).count()
        last = spark.sql(f"DESCRIBE HISTORY {fq(t)} LIMIT 1").select("operationMetrics").first()[0] or {}
        print(f"  {fq(t)}: összesen {total} sor, utolsó írás +{last.get('numOutputRows', 0)}")


# ---------- GTFS-Realtime közös logika (3 feed használja) ----------
GTFS_RT_URL = "https://go.bkk.hu/api/query/v1/ws/gtfs-rt/full/{feed}.pb"
GTFS_RT_SCHEMA = T.StructType([
    T.StructField("feed", T.StringType()),
    T.StructField("feed_timestamp_unix", T.LongType()),
    T.StructField("feed_timestamp", T.TimestampType()),
    T.StructField("gtfs_realtime_version", T.StringType()),
    T.StructField("fetched_at", T.TimestampType()),
    T.StructField("entity_id", T.StringType()),
    T.StructField("entity_json", T.StringType()),
])


def fetch_gtfs_rt(feed, table):
    """Protobuf feed letöltése, dekódolása, entitásonként egy sor közvetlenül a Delta táblába."""
    r = http_get(GTFS_RT_URL.format(feed=feed))
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.ParseFromString(r.content)
    ts = msg.header.timestamp or None
    feed_ts = datetime.fromtimestamp(ts, tz=timezone.utc) if ts else None
    fetched_at = utc_now()
    rows = [(feed, ts, feed_ts, msg.header.gtfs_realtime_version, fetched_at, e.id,
             json.dumps(MessageToDict(e), ensure_ascii=False))
            for e in msg.entity]
    return append_to_bronze(table, rows, GTFS_RT_SCHEMA)


print(f"env={ENV} | run_mode={RUN_MODE} | cél={CATALOG}.{SCHEMA}")

# COMMAND ----------

# DBTITLE 1,1. GTFS statikus
# MAGIC %md
# MAGIC ## 1. GTFS statikus menetrend (`budapest_gtfs.zip`)
# MAGIC Nem igényel API kulcsot. A ZIP minden `.txt` fájlja külön táblába kerül: `bronze.gtfs_static_<fájlnév>` (pl. `gtfs_static_stops`), `_snapshot_ts` oszloppal. Ha a ZIP nem változott (SHA-256), a letöltés kimarad. Mindig batch módban fut (napi frissítés elég).

# COMMAND ----------

# DBTITLE 1,GTFS statikus betöltés
GTFS_STATIC_URL = "https://go.bkk.hu/api/static/v1/public-gtfs/budapest_gtfs.zip"
# A Spark nem tud ZIP-en belüli CSV-t olvasni, ezért a fájlok csak a betöltés idejére kerülnek
# egy ideiglenes volume mappába, utána törlődnek. Tartósan csak a Delta táblák maradnak.
STAGING_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/landing/_staging"


def gtfs_static_already_loaded(sha):
    t = fq("gtfs_static_feed_info")
    if not spark.catalog.tableExists(t) or "_zip_sha256" not in spark.table(t).columns:
        return False
    return spark.table(t).where(F.col("_zip_sha256") == sha).limit(1).count() > 0


def fetch_gtfs_static():
    content = http_get(GTFS_STATIC_URL, with_key=False, timeout=300).content
    sha = hashlib.sha256(content).hexdigest()
    if gtfs_static_already_loaded(sha):
        print("  GTFS ZIP változatlan – betöltés kihagyva")
        return
    snapshot_ts = utc_now()
    staging = f"{STAGING_ROOT}/gtfs_static_{snapshot_ts:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"
    os.makedirs(staging, exist_ok=True)
    try:
        stems = []
        with zipfile.ZipFile(io.BytesIO(content)) as z:
            for member in z.namelist():
                if member.endswith(".txt"):
                    stem = os.path.basename(member)[:-4]
                    with z.open(member) as src, open(f"{staging}/{stem}.txt", "wb") as dst:
                        shutil.copyfileobj(src, dst, 16 * 1024 * 1024)
                    stems.append(stem)
        for stem in sorted(stems):
            (spark.read.option("header", "true").csv(f"{staging}/{stem}.txt")   # minden oszlop STRING
                .withColumn("_snapshot_ts", F.lit(snapshot_ts))
                .withColumn("_zip_sha256", F.lit(sha))
                .withColumn("_ingested_at", F.current_timestamp())
                .write.mode("append").option("mergeSchema", "true")
                .saveAsTable(fq(f"gtfs_static_{stem}")))
            print(f"  {fq(f'gtfs_static_{stem}')}: betöltve")
    finally:
        shutil.rmtree(staging, ignore_errors=True)


register_source("gtfs_static", fetch_gtfs_static, realtime=False)

# COMMAND ----------

# DBTITLE 1,2. GTFS-RT VehiclePositions
# MAGIC %md
# MAGIC ## 2. GTFS-Realtime – VehiclePositions
# MAGIC Járműpozíciók (`VehiclePositions.pb`, API kulcs szükséges). Cél: `bronze.gtfs_rt_vehicle_positions`, entitásonként egy sor, a teljes entitás `entity_json` oszlopban.

# COMMAND ----------

# DBTITLE 1,VehiclePositions betöltés
register_source(
    "gtfs_rt_vehicle_positions",
    fetch_fn=lambda: fetch_gtfs_rt("VehiclePositions", "gtfs_rt_vehicle_positions"),
    poll_seconds=POLL_SECONDS,
)

# COMMAND ----------

# DBTITLE 1,3. GTFS-RT TripUpdates
# MAGIC %md
# MAGIC ## 3. GTFS-Realtime – TripUpdates
# MAGIC Menet-előrejelzések / késések (`TripUpdates.pb`, ~6 MB / lekérés). Cél: `bronze.gtfs_rt_trip_updates`. Ritkábban pollozzuk (min. 60 s).

# COMMAND ----------

# DBTITLE 1,TripUpdates betöltés
register_source(
    "gtfs_rt_trip_updates",
    fetch_fn=lambda: fetch_gtfs_rt("TripUpdates", "gtfs_rt_trip_updates"),
    poll_seconds=max(POLL_SECONDS, 60),
)

# COMMAND ----------

# DBTITLE 1,4. GTFS-RT Alerts
# MAGIC %md
# MAGIC ## 4. GTFS-Realtime – Alerts
# MAGIC Forgalmi változások, zavarok (`Alerts.pb`). Cél: `bronze.gtfs_rt_alerts`.

# COMMAND ----------

# DBTITLE 1,Alerts betöltés
register_source(
    "gtfs_rt_alerts",
    fetch_fn=lambda: fetch_gtfs_rt("Alerts", "gtfs_rt_alerts"),
    poll_seconds=max(POLL_SECONDS, 120),
)

# COMMAND ----------

# DBTITLE 1,5. FUTÁR API
# MAGIC %md
# MAGIC ## 5. FUTÁR REST API (`futar.bkk.hu/.../otp/api/where/`)
# MAGIC JSON válaszok, API kulcs szükséges (dokumentáció: `futar-openapi.yaml` az OpenData oldalon). Minden végpont külön táblába kerül (`bronze.futar_<név>`), a teljes válasz a `response_json` oszlopban. Új végpont: bővítsd a `FUTAR_ENDPOINTS` szótárat.

# COMMAND ----------

# DBTITLE 1,FUTÁR API betöltés
FUTAR_BASE_URL = "https://futar.bkk.hu/api/query/v1/ws/otp/api/where/"
FUTAR_SCHEMA = T.StructType([
    T.StructField("endpoint", T.StringType()),
    T.StructField("request_params", T.StringType()),
    T.StructField("fetched_at", T.TimestampType()),
    T.StructField("server_time_ms", T.LongType()),
    T.StructField("server_time", T.TimestampType()),
    T.StructField("response_json", T.StringType()),
])

# tábla neve -> végpont, paraméterek, poll gyakoriság
FUTAR_ENDPOINTS = {
    "futar_vehicles_for_location": {
        "endpoint": "vehicles-for-location.json",
        "params": {"lat": 47.4979, "lon": 19.0402, "radius": 20000, "includeReferences": "false"},
        "poll_seconds": POLL_SECONDS,
    },
    "futar_alert_search": {
        "endpoint": "alert-search.json",
        "params": {"query": "", "includeReferences": "true"},
        "poll_seconds": max(POLL_SECONDS, 300),
    },
}


def fetch_futar(table, endpoint, params):
    r = http_get(FUTAR_BASE_URL + endpoint, params={**params, "version": 4})
    body = r.json()
    if body.get("status") != "OK":
        raise RuntimeError(f"FUTÁR hiba ({endpoint}): {body.get('status')} {body.get('text')}")
    server_ms = body.get("currentTime")
    server_ts = datetime.fromtimestamp(server_ms / 1000, tz=timezone.utc) if server_ms else None
    row = (endpoint, json.dumps(params), utc_now(), server_ms, server_ts, r.text)
    return append_to_bronze(table, [row], FUTAR_SCHEMA)


for table, cfg in FUTAR_ENDPOINTS.items():
    register_source(
        table,
        fetch_fn=lambda t=table, c=cfg: fetch_futar(t, c["endpoint"], c["params"]),
        poll_seconds=cfg["poll_seconds"],
    )

# COMMAND ----------

# DBTITLE 1,6. Streaming futtatás
# MAGIC %md
# MAGIC ## 6. Streaming futtatás
# MAGIC Csak `run_mode = stream` esetén csinál valamit: a realtime források pollerei `poll_seconds`-onként közvetlenül a Delta táblákba fűznek, `stream_minutes` ideig, utána leállnak. Serverlessen és klasszikus clusteren is működik.
# MAGIC
# MAGIC A bronze táblák csak hozzáfűzést kapnak, ezért streaming forrásként olvashatók, pl. a silver rétegben: `read_bronze_stream("gtfs_rt_vehicle_positions")` (= `spark.readStream.table(...)`).
# MAGIC
# MAGIC Folyamatos üzemhez: Job, `run_mode=stream`, nagy `stream_minutes`, vagy *continuous* job trigger.

# COMMAND ----------

# DBTITLE 1,Streaming futtatás
def stop_pollers():
    for ev in POLLERS.values():
        ev.set()
    POLLERS.clear()


if RUN_MODE != "stream":
    print("batch mód – minden forrás már beíródott a Delta táblájába a saját szekciójában.")
else:
    deadline = time.time() + STREAM_MINUTES * 60
    print(f"Pollerek futnak {STREAM_MINUTES} percig: {', '.join(POLLERS)}")
    try:
        while time.time() < deadline:
            time.sleep(min(60, max(1, deadline - time.time())))
            print(f"  még {max(0, int((deadline - time.time()) // 60))} perc")
    finally:
        stop_pollers()
        print("Pollerek leállítva.")

# COMMAND ----------

# DBTITLE 1,7. Ellenőrzés
# MAGIC %md
# MAGIC ## 7. Ellenőrzés
# MAGIC A `bkk_<env>.bronze` séma összes táblájának sorszáma és az utolsó írás által hozzáadott sorok.

# COMMAND ----------

# DBTITLE 1,Bronze táblák állapota
bronze_tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}").collect() if not r.isTemporary]
show_table_stats(sorted(bronze_tables))