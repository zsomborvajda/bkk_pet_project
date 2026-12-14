# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: poll GTFS-realtime feeds into the landing volume
# MAGIC BKK only offers full snapshots over HTTP (no push/stream), refreshed every >= 10 s.
# MAGIC This notebook polls VehiclePositions, TripUpdates and Alerts for `run_minutes` and saves each *new* snapshot
# MAGIC as a raw `.pb` file: `gtfs_rt/<feed>/date=YYYY-MM-DD/<feed>_<header timestamp>.pb`.
# MAGIC Snapshots are named by the feed's own timestamp, so an unchanged feed is never saved twice, even across runs.
# MAGIC `gtfs_rt_load` turns the files into Delta tables.

# COMMAND ----------

# MAGIC %pip install -q gtfs-realtime-bindings "protobuf>=6.31.1,<7"
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import os
import time
from datetime import datetime, timezone

import requests
from google.transit import gtfs_realtime_pb2

dbutils.widgets.text("run_minutes", "10")
dbutils.widgets.text("poll_seconds", "15")                # VehiclePositions (~250 KB per snapshot)
dbutils.widgets.text("trip_updates_poll_seconds", "60")   # TripUpdates (~6 MB per snapshot)
dbutils.widgets.text("alerts_poll_seconds", "60")         # Alerts (~70 KB, changes rarely)
RUN_MINUTES = float(dbutils.widgets.get("run_minutes"))
INTERVALS = {
    feed: max(MIN_POLL_SECONDS, int(dbutils.widgets.get(widget)))
    for feed, widget in [("vehicle_positions", "poll_seconds"),
                         ("trip_updates", "trip_updates_poll_seconds"),
                         ("alerts", "alerts_poll_seconds")]
}

API_KEY = bkk_api_key()
session = requests.Session()


class StopPolling(Exception):
    pass


def redact(text: str) -> str:
    # requests puts the full URL (with ?key=...) in its error messages
    return str(text).replace(API_KEY, "***")


def fetch(feed_name: str) -> bytes:
    r = session.get(f"{RT_BASE_URL}/{feed_name}.pb", params={"key": API_KEY}, timeout=30)
    if r.status_code in (401, 403):
        raise StopPolling(f"{feed_name}: HTTP {r.status_code} - check the bkk_api_key secret")
    r.raise_for_status()
    return r.content


def land(feed: str, payload: bytes):
    """Save the snapshot unless this feed timestamp is already landed. Returns (path, is_new)."""
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.ParseFromString(payload)
    ts = msg.header.timestamp
    day = datetime.fromtimestamp(ts, timezone.utc)
    day_dir = f"{RT_LANDING}/{feed}/date={day:%Y-%m-%d}"
    final = f"{day_dir}/{feed}_{ts}.pb"
    if os.path.exists(final):
        return final, False
    os.makedirs(day_dir, exist_ok=True)
    tmp = f"{day_dir}/.{feed}_{ts}.pb.tmp"   # hidden name: Auto Loader never picks up a half-written file
    with open(tmp, "wb") as f:
        f.write(payload)
    os.replace(tmp, final)
    return final, True

# COMMAND ----------

# DBTITLE 1,Poll
stats = {feed: {"new": 0, "unchanged": 0, "errors": 0} for feed in RT_FEEDS}
next_due = {feed: 0.0 for feed in RT_FEEDS}
deadline = time.monotonic() + RUN_MINUTES * 60

while time.monotonic() < deadline:
    for feed, feed_name in RT_FEEDS.items():
        if time.monotonic() < next_due[feed]:
            continue
        next_due[feed] = time.monotonic() + INTERVALS[feed]
        try:
            path, is_new = land(feed, fetch(feed_name))
            stats[feed]["new" if is_new else "unchanged"] += 1
            if is_new:
                print(f"{datetime.now(timezone.utc):%H:%M:%S} {os.path.basename(path)}")
        except StopPolling:
            raise
        except requests.HTTPError as e:
            stats[feed]["errors"] += 1
            code = e.response.status_code
            print(f"{feed}: HTTP {code}")
            if code == 429:   # BKK may throttle keys with unusually high load
                next_due = {f: time.monotonic() + 60 for f in RT_FEEDS}
        except Exception as e:
            stats[feed]["errors"] += 1
            print(f"{feed}: {type(e).__name__}: {redact(e)}")
    now = time.monotonic()
    time.sleep(max(0.5, min(min(next_due.values()), deadline) - now))

print("Poller finished:", stats)
