# Databricks notebook source
# MAGIC %md
# MAGIC # GTFS-realtime poller → landing Volume
# MAGIC
# MAGIC `run_minutes` percen át lekéri a BKK három GTFS-realtime feedjét, mindegyiket a saját gyakoriságával
# MAGIC (VehiclePositions 15 mp, TripUpdates 60 mp, Alerts 300 mp alapból), és a nyers `.pb` fájlokat
# MAGIC a landing Volume-ba menti:
# MAGIC
# MAGIC `/Volumes/bkk_<env>/bronze/landing/gtfs_rt/<feed>/date=YYYY-MM-DD/YYYYMMDDTHHMMSSZ.pb`
# MAGIC
# MAGIC Ha egy feed tartalma nem változott az előző lekérés óta, nem mentjük újra.
# MAGIC A bronze táblákba a `bkk_bronze_fadam` notebook tölti be (Auto Loader).

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
dbutils.widgets.text("run_minutes", "10")
dbutils.widgets.text("vehicle_positions_interval_sec", "15")
dbutils.widgets.text("trip_updates_interval_sec", "60")
dbutils.widgets.text("alerts_interval_sec", "300")

ENV = dbutils.widgets.get("env")
RUN_MINUTES = float(dbutils.widgets.get("run_minutes"))

BKK_TOKEN = dbutils.secrets.get("bkk_project", "bkk_api_key")

CATALOG = f"bkk_{ENV}"
LANDING = f"/Volumes/{CATALOG}/bronze/landing/gtfs_rt"
BASE_URL = "https://go.bkk.hu/api/query/v1/ws/gtfs-rt/full"
FEEDS = {
    "vehicle_positions": "VehiclePositions",
    "trip_updates": "TripUpdates",
    "alerts": "Alerts",
}
# a BKK 5 mp-nél sűrűbb lekérést nem javasol
INTERVALS = {feed: max(5.0, float(dbutils.widgets.get(f"{feed}_interval_sec"))) for feed in FEEDS}

spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`bronze`.`landing`")
print(f"env={ENV}  landing={LANDING}  run_minutes={RUN_MINUTES}  intervals={INTERVALS}")

# COMMAND ----------

import hashlib
import os
import time
from datetime import datetime, timezone

import requests

session = requests.Session()
last_hash = {}
stats = {feed: {"saved": 0, "unchanged": 0, "error": 0} for feed in FEEDS}


def poll_feed(feed: str, endpoint: str):
    now = datetime.now(timezone.utc)
    try:
        resp = session.get(f"{BASE_URL}/{endpoint}.pb", params={"key": BKK_TOKEN}, timeout=30)
    except requests.RequestException as e:
        # A kivétel szövege tartalmazza az URL-t (benne a kulccsal), ezért csak a típusát írjuk ki.
        stats[feed]["error"] += 1
        print(f"{now:%H:%M:%S} {feed}: {type(e).__name__}")
        return
    if resp.status_code != 200 or not resp.content:
        stats[feed]["error"] += 1
        print(f"{now:%H:%M:%S} {feed}: HTTP {resp.status_code}, {len(resp.content)} bájt")
        return

    digest = hashlib.sha256(resp.content).hexdigest()
    if digest == last_hash.get(feed):
        stats[feed]["unchanged"] += 1
        return

    target_dir = f"{LANDING}/{feed}/date={now:%Y-%m-%d}"
    os.makedirs(target_dir, exist_ok=True)
    with open(f"{target_dir}/{now:%Y%m%dT%H%M%S}Z.pb", "wb") as f:
        f.write(resp.content)
    last_hash[feed] = digest
    stats[feed]["saved"] += 1


# Minden feednek saját esedékességi ideje van; az első körben mindegyiket lekérjük.
start = time.monotonic()
deadline = start + RUN_MINUTES * 60
next_due = {feed: start for feed in FEEDS}
while True:
    now_mono = time.monotonic()
    if now_mono >= deadline:
        break
    for feed, endpoint in FEEDS.items():
        if now_mono >= next_due[feed]:
            poll_feed(feed, endpoint)
            next_due[feed] += INTERVALS[feed]
            if next_due[feed] < time.monotonic():  # ha lemaradtunk, ne próbáljuk behozni sorozatlövéssel
                next_due[feed] = time.monotonic() + INTERVALS[feed]
    time.sleep(max(0.0, min(min(next_due.values()), deadline) - time.monotonic()))

print(stats)
dbutils.notebook.exit(str(stats))
