# Databricks notebook source
# Shared settings for the bronze ingest notebooks. Include with: %run ./_config
# Source documentation: https://opendata.bkk.hu/data-sources  (data: "BKK Zrt., CC BY 4.0")

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")

CATALOG = f"bkk_{ENV}"
SCHEMA = "bronze"
VOLUME = "landing"

LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
STATIC_LANDING = f"{LANDING}/gtfs_static"
RT_LANDING = f"{LANDING}/gtfs_rt"
CHECKPOINTS = f"{LANDING}/_checkpoints"

# Static timetable: no key needed, BKK refreshes it every few days.
GTFS_STATIC_URL = "https://go.bkk.hu/api/static/v1/public-gtfs/budapest_gtfs.zip"

# GTFS-realtime: full snapshots, refreshed by BKK every >= 10 s; BKK asks for no polling faster than every 5 s.
RT_BASE_URL = "https://go.bkk.hu/api/query/v1/ws/gtfs-rt/full"
RT_FEEDS = {
    # landing folder / bronze table suffix -> BKK feed name
    "vehicle_positions": "VehiclePositions",
    "trip_updates": "TripUpdates",
    "alerts": "Alerts",
}
MIN_POLL_SECONDS = 5


def bkk_api_key() -> str:
    return dbutils.secrets.get("bkk_project", "bkk_api_key")


def table(name: str) -> str:
    return f"`{CATALOG}`.`{SCHEMA}`.`{name}`"


spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`{VOLUME}`")
print(f"env={ENV} catalog={CATALOG} landing={LANDING}")
