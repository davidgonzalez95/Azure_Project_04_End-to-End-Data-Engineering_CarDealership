# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Silver: clean and enrich the sales
# MAGIC
# MAGIC Reads every Parquet file that ADF has landed in `bronze/rawdata` (the initial load plus each
# MAGIC incremental file) and rebuilds `silver.sales`. Rebuilding is cheap at this size and keeps silver an exact
# MAGIC copy of bronze; the gold layer is updated with MERGE, so re-running is safe.
# MAGIC
# MAGIC The cleaning rules live in `lib/transformations.py` and are unit-tested in `tests/`.

# COMMAND ----------

from lib.transformations import to_silver

dbutils.widgets.text("storage_account", "<storage-account>")
dbutils.widgets.text("catalog", "cars_catalog")
storage = dbutils.widgets.get("storage_account")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

bronze = spark.read.parquet(f"abfss://bronze@{storage}.dfs.core.windows.net/rawdata")
silver = to_silver(bronze)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data-quality checks
# MAGIC The run stops if a row would be lost or a key is empty, before anything is written.

# COMMAND ----------

from pyspark.sql import functions as F

n_bronze, n_silver = bronze.dropDuplicates().count(), silver.count()
assert n_bronze == n_silver, f"Silver has {n_silver} rows, bronze {n_bronze}"
for key in ["Branch_ID", "Dealer_ID", "Model_ID", "Date_ID"]:
    missing = silver.filter(F.col(key).isNull()).count()
    assert missing == 0, f"{missing} rows without {key}"
print("Rows without a valid calendar date:", silver.filter(F.col("Sale_Date").isNull()).count())

# COMMAND ----------

silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.sales")
display(spark.table(f"{catalog}.silver.sales").limit(10))
