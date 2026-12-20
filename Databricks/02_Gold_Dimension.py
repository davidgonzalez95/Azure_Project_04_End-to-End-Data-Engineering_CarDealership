# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Gold: one dimension (slowly changing, type 1)
# MAGIC
# MAGIC One notebook for the four dimensions: the job runs it four times in parallel with the widget
# MAGIC `dimension` = `branch`, `dealer`, `model` or `date`.
# MAGIC
# MAGIC - New business keys get a surrogate key after the current maximum.
# MAGIC - Existing keys keep their surrogate key and their attributes are overwritten (type 1).
# MAGIC - Every dimension has an **unknown member** with key `-1`, so fact rows are never dropped.

# COMMAND ----------

from delta.tables import DeltaTable
from lib.transformations import date_attributes, dimension_increment, with_unknown_member

dbutils.widgets.dropdown("dimension", "branch", ["branch", "dealer", "model", "date"])
dbutils.widgets.text("catalog", "cars_catalog")
dimension = dbutils.widgets.get("dimension")
catalog = dbutils.widgets.get("catalog")

DIMENSIONS = {
    "branch": ("Branch_ID", ["BranchName"]),
    "dealer": ("Dealer_ID", ["DealerName"]),
    "model": ("Model_ID", ["Model_Category", "Product_Name"]),
    "date": ("Sale_Date", ["Year", "Quarter", "Month", "Month_Name", "Day", "Weekday"]),
}
business_key, attributes = DIMENSIONS[dimension]
surrogate_key = f"dim_{dimension}_key"
target = f"{catalog}.gold.dim_{dimension}"

# COMMAND ----------

silver = spark.table(f"{catalog}.silver.sales")
source = date_attributes(silver) if dimension == "date" else silver
exists = spark.catalog.tableExists(target)
existing = spark.table(target) if exists else None
increment = dimension_increment(source, existing, business_key, attributes, surrogate_key)

# COMMAND ----------

if not exists:
    with_unknown_member(increment, surrogate_key).write.format("delta").saveAsTable(target)
else:
    (
        DeltaTable.forName(spark, target).alias("t")
        .merge(increment.alias("s"), f"t.{surrogate_key} = s.{surrogate_key}")
        .whenMatchedUpdate(set={a: f"s.{a}" for a in attributes})
        .whenNotMatchedInsertAll()
        .execute()
    )

display(spark.table(target).orderBy(surrogate_key).limit(10))
