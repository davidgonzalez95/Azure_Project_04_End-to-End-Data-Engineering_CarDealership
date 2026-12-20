# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: fact_sales
# MAGIC
# MAGIC Joins silver to the four dimensions and MERGEs on (branch, dealer, model, Date_ID), the grain of the
# MAGIC source row, so an incremental file can be loaded twice without duplicating revenue.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from lib.transformations import build_fact

dbutils.widgets.text("catalog", "cars_catalog")
catalog = dbutils.widgets.get("catalog")
gold = f"{catalog}.gold"
target = f"{gold}.fact_sales"

# COMMAND ----------

silver = spark.table(f"{catalog}.silver.sales")
fact = build_fact(
    silver,
    spark.table(f"{gold}.dim_branch"),
    spark.table(f"{gold}.dim_dealer"),
    spark.table(f"{gold}.dim_model"),
    spark.table(f"{gold}.dim_date"),
)

# COMMAND ----------

if not spark.catalog.tableExists(target):
    fact.write.format("delta").saveAsTable(target)
else:
    keys = ["dim_branch_key", "dim_dealer_key", "dim_model_key", "Date_ID"]
    (
        DeltaTable.forName(spark, target).alias("t")
        .merge(fact.alias("s"), " AND ".join(f"t.{k} = s.{k}" for k in keys))
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

# Reconciliation: gold revenue must equal silver revenue.
gold_rev = spark.table(target).agg(F.sum("Revenue")).first()[0]
silver_rev = silver.agg(F.sum("Revenue")).first()[0]
assert gold_rev == silver_rev, f"Revenue mismatch: gold {gold_rev}, silver {silver_rev}"
display(spark.table(target).limit(10))
