# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Unity Catalog setup (run once)
# MAGIC
# MAGIC Creates the catalog and the `silver` and `gold` schemas. The bronze layer stays as Parquet files in
# MAGIC ADLS (`bronze/rawdata`), written by Azure Data Factory.
# MAGIC
# MAGIC Before running it, an admin creates in Catalog Explorer:
# MAGIC 1. a **storage credential** backed by the Databricks Access Connector (managed identity) that has
# MAGIC    *Storage Blob Data Contributor* on the storage account;
# MAGIC 2. **external locations** for the `bronze`, `silver` and `gold` containers.
# MAGIC
# MAGIC No keys or secrets are needed in any notebook.

# COMMAND ----------

dbutils.widgets.text("storage_account", "<storage-account>")
dbutils.widgets.text("catalog", "cars_catalog")
storage = dbutils.widgets.get("storage_account")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
for schema in ["silver", "gold"]:
    location = f"abfss://{schema}@{storage}.dfs.core.windows.net/"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} MANAGED LOCATION '{location}'")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
