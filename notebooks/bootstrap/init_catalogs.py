# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
env = dbutils.widgets.get("env")
print

# COMMAND ----------

# Katalógus létrehozása dinamikusan a kiválasztott környezet alapján
catalog = f"bkk_{env}"
managed_location = f"abfss://unity-catalog-storage@dbstorage5sijqzsbph2pe.dfs.core.windows.net/7405608524505370/{catalog}"
spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}` MANAGED LOCATION '{managed_location}'")
spark.sql(f"USE CATALOG `{catalog}`")

# Bronze, Silver, Gold sémák létrehozása
for schema in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    print(f"Schema létrehozva: bkk_{env}.{schema}")

print(f"\nKatalógus és sémák inicializálva: bkk_{env} [bronze, silver, gold]")

# COMMAND ----------

user_dict = {
    "kosa": "tamas.kosa@dataexpert.hu",
    "bihari": "tamas.bihari@dataexpert.hu",
    "lorincz": "tamas.lorincz@dataexpert.hu",
    "hidegkuti": "istvan.hidegkuti@dataexpert.hu",
    "fulop": "adam.fulop@dataexpert.hu",
    "toth": "bence.toth@dataexpert.hu",
    "szabo": "richard.szabo@dataexpert.hu",
    "vajda": "vajda.zsombor@madis.hu"
}

# COMMAND ----------

# Jogosultságok beállítása a kiválasztott környezet alapján
if env in ["test", "prod"]:
    # Test és Prod esetén minden felhasználó kap hozzáférést
    users_to_grant = list(user_dict.values())
    print(f"Környezet: {env} -> Minden felhasználó kap hozzáférést ({len(users_to_grant)} fő)")
else:
    # Egyéni környezet esetén csak az adott felhasználó kap hozzáférést
    if env in user_dict:
        users_to_grant = [user_dict[env]]
        print(f"Környezet: {env} -> Csak {user_dict[env]} kap hozzáférést")
    else:
        users_to_grant = []
        print(f"FIGYELEM: '{env}' nem található a user_dict-ben!")

# Jogosultságok kiosztása
for user_email in users_to_grant:
    # Katalógus szintű jogosultságok
    spark.sql(f"GRANT USE CATALOG ON CATALOG `{catalog}` TO `{user_email}`")
    spark.sql(f"GRANT CREATE SCHEMA ON CATALOG `{catalog}` TO `{user_email}`")
    print(f"  ✅ Katalógus jogosultság megadva: {user_email} -> {catalog}")

    # Séma szintű jogosultságok (bronze, silver, gold)
    for schema in ["bronze", "silver", "gold"]:
        spark.sql(f"GRANT USE SCHEMA ON SCHEMA `{catalog}`.`{schema}` TO `{user_email}`")
        spark.sql(f"GRANT CREATE TABLE ON SCHEMA `{catalog}`.`{schema}` TO `{user_email}`")
        spark.sql(f"GRANT SELECT ON SCHEMA `{catalog}`.`{schema}` TO `{user_email}`")
        spark.sql(f"GRANT MODIFY ON SCHEMA `{catalog}`.`{schema}` TO `{user_email}`")
        # landing volume for raw files (bronze ingest)
        spark.sql(f"GRANT CREATE VOLUME, READ VOLUME, WRITE VOLUME ON SCHEMA `{catalog}`.`{schema}` TO `{user_email}`")
        print(f"  ✅ Séma jogosultság megadva: {user_email} -> {catalog}.{schema}")

print(f"\n🎯 Jogosultságok sikeresen beállítva a(z) '{env}' környezethez.")