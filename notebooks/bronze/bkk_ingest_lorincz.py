# Databricks notebook source
BKK_TOKEN = dbutils.secrets.get("bkk_project","bkk_api_key")


# COMMAND ----------

dbutils.widgets.dropdown("env", "test", ["test", "kosa", "bihari", "lorincz", "hidegkuti", "fulop", "toth", "szabo", "vajda", "prod"])
ENV = dbutils.widgets.get("env")
print(ENV)
 
BKK_TOKEN = dbutils.secrets.get("bkk_project", "bkk_api_key")