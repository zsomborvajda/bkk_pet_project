# Databricks notebook source
# MAGIC %md
# MAGIC # Statikus GTFS: bronze → silver
# MAGIC
# MAGIC A `bronze.gtfs_static_*` táblákból típusos silver táblákat készít. Minden futás az aktuális
# MAGIC menetrenddel írja felül őket.
# MAGIC
# MAGIC | tábla | tartalom |
# MAGIC |---|---|
# MAGIC | `silver.agency` | üzemeltetők (BKK, MÁV-HÉV) |
# MAGIC | `silver.feed_info` | a menetrend verziója és érvényessége |
# MAGIC | `silver.routes` | viszonylatok: rövid név, típus, szín |
# MAGIC | `silver.stops` | megállók: név, koordináta |
# MAGIC | `silver.trips` | járatok: viszonylat, irány, célállomás |
# MAGIC | `silver.stop_times` | menetrend: járatonként és megállónként a tervezett idő |
# MAGIC | `silver.calendar_dates` | melyik napon melyik `service_id` közlekedik |
# MAGIC | `silver.shapes` | útvonal-geometriák pontjai |
# MAGIC
# MAGIC A GTFS időpontok (`arrival_time`) lehetnek 24:00 fölött is (éjfél utáni járatok). Ezért a
# MAGIC `*_sec` oszlopok a szolgáltatási nap kezdetétől eltelt másodperceket tartalmazzák.

# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")
CATALOG = f"bkk_{ENV}"
spark.sql(f"USE CATALOG `{CATALOG}`")
print(f"env={ENV}")


def hms_to_sec(col: str) -> str:
    """'25:10:00' → 90600 (SQL kifejezés)."""
    return (
        f"try_cast(split({col}, ':')[0] AS INT) * 3600 + "
        f"try_cast(split({col}, ':')[1] AS INT) * 60 + "
        f"try_cast(split({col}, ':')[2] AS INT)"
    )


# COMMAND ----------

STATEMENTS = {
    "agency": """
        CREATE OR REPLACE TABLE silver.agency AS
        SELECT agency_id, agency_name, agency_url, agency_timezone, agency_lang, agency_phone,
               _feed_version AS feed_version
        FROM bronze.gtfs_static_agency
    """,
    "feed_info": """
        CREATE OR REPLACE TABLE silver.feed_info AS
        SELECT feed_id, feed_publisher_name, feed_lang,
               to_date(feed_start_date, 'yyyyMMdd') AS feed_start_date,
               to_date(feed_end_date, 'yyyyMMdd') AS feed_end_date,
               feed_version, _loaded_at AS loaded_at
        FROM bronze.gtfs_static_feed_info
    """,
    "routes": """
        CREATE OR REPLACE TABLE silver.routes AS
        SELECT route_id, agency_id, route_short_name, route_long_name, route_desc,
               try_cast(route_type AS INT) AS route_type,
               CASE try_cast(route_type AS INT)
                   WHEN 0 THEN 'villamos' WHEN 1 THEN 'metró' WHEN 2 THEN 'vasút' WHEN 3 THEN 'busz'
                   WHEN 4 THEN 'hajó' WHEN 6 THEN 'libegő' WHEN 7 THEN 'sikló / fogaskerekű'
                   WHEN 11 THEN 'trolibusz' WHEN 109 THEN 'HÉV' WHEN 800 THEN 'trolibusz'
                   WHEN 900 THEN 'villamos' WHEN 1000 THEN 'hajó'
                   ELSE 'egyéb'
               END AS route_type_name,
               route_color, route_text_color,
               try_cast(route_sort_order AS INT) AS route_sort_order,
               _feed_version AS feed_version
        FROM bronze.gtfs_static_routes
    """,
    "stops": """
        CREATE OR REPLACE TABLE silver.stops AS
        SELECT stop_id, stop_name, stop_code,
               try_cast(stop_lat AS DOUBLE) AS stop_lat,
               try_cast(stop_lon AS DOUBLE) AS stop_lon,
               try_cast(location_type AS INT) AS location_type,
               location_sub_type, parent_station,
               try_cast(wheelchair_boarding AS INT) AS wheelchair_boarding,
               _feed_version AS feed_version
        FROM bronze.gtfs_static_stops
    """,
    "trips": """
        CREATE OR REPLACE TABLE silver.trips CLUSTER BY (trip_id) AS
        SELECT trip_id, route_id, service_id, trip_headsign,
               try_cast(direction_id AS INT) AS direction_id,
               block_id, shape_id,
               try_cast(wheelchair_accessible AS INT) AS wheelchair_accessible,
               try_cast(bikes_allowed AS INT) AS bikes_allowed,
               _feed_version AS feed_version
        FROM bronze.gtfs_static_trips
    """,
    "stop_times": f"""
        CREATE OR REPLACE TABLE silver.stop_times CLUSTER BY (trip_id) AS
        SELECT trip_id, stop_id,
               try_cast(stop_sequence AS INT) AS stop_sequence,
               arrival_time, departure_time,
               {hms_to_sec('arrival_time')} AS arrival_sec,
               {hms_to_sec('departure_time')} AS departure_sec,
               stop_headsign,
               try_cast(pickup_type AS INT) AS pickup_type,
               try_cast(drop_off_type AS INT) AS drop_off_type,
               try_cast(shape_dist_traveled AS DOUBLE) AS shape_dist_traveled,
               _feed_version AS feed_version
        FROM bronze.gtfs_static_stop_times
    """,
    "calendar_dates": """
        CREATE OR REPLACE TABLE silver.calendar_dates AS
        SELECT service_id,
               to_date(date, 'yyyyMMdd') AS service_date,
               try_cast(exception_type AS INT) AS exception_type,
               _feed_version AS feed_version
        FROM bronze.gtfs_static_calendar_dates
    """,
    "shapes": """
        CREATE OR REPLACE TABLE silver.shapes CLUSTER BY (shape_id) AS
        SELECT shape_id,
               try_cast(shape_pt_sequence AS INT) AS shape_pt_sequence,
               try_cast(shape_pt_lat AS DOUBLE) AS shape_pt_lat,
               try_cast(shape_pt_lon AS DOUBLE) AS shape_pt_lon,
               try_cast(shape_dist_traveled AS DOUBLE) AS shape_dist_traveled,
               _feed_version AS feed_version
        FROM bronze.gtfs_static_shapes
    """,
}

counts = {}
for name, stmt in STATEMENTS.items():
    spark.sql(stmt)
    counts[name] = spark.table(f"silver.{name}").count()
    print(f"silver.{name}: {counts[name]} sor")

# COMMAND ----------

import json

dbutils.notebook.exit(json.dumps(counts))
