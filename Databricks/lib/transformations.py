"""Pure PySpark transformations for the Car Dealership pipeline.

They only take and return DataFrames (no reads, writes or Delta calls), so the notebooks stay thin and the
logic can be unit-tested with a local SparkSession (see tests/).
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

UNKNOWN_KEY = -1

SOURCE_COLUMNS = [
    "Branch_ID", "Dealer_ID", "Model_ID", "Revenue", "Units_Sold", "Date_ID",
    "Day", "Month", "Year", "BranchName", "DealerName", "Product_Name",
]


def to_silver(bronze: DataFrame) -> DataFrame:
    """Clean and enrich the raw sales rows.

    - trims text columns and casts numbers;
    - fills a missing DealerName with the name the same Dealer_ID has in other rows, else "Unknown";
    - builds Sale_Date from Year/Month/Day (null when the source date does not exist: the data has 29-02-2019);
    - adds Model_Category (brand prefix of Model_ID) and Revenue_Per_Unit;
    - drops exact duplicates (the same file can be ingested twice).
    """
    df = bronze.select(*SOURCE_COLUMNS)
    for c in ["Branch_ID", "Dealer_ID", "Model_ID", "Date_ID", "BranchName", "DealerName", "Product_Name"]:
        df = df.withColumn(c, F.nullif(F.trim(F.col(c)), F.lit("")))
    df = (
        df.withColumn("Revenue", F.col("Revenue").cast("long"))
        .withColumn("Units_Sold", F.col("Units_Sold").cast("int"))
        .withColumn("Day", F.col("Day").cast("int"))
        .withColumn("Month", F.col("Month").cast("int"))
        .withColumn("Year", F.col("Year").cast("int"))
    )
    by_dealer = Window.partitionBy("Dealer_ID")
    df = df.withColumn(
        "DealerName",
        F.coalesce(F.col("DealerName"), F.first("DealerName", ignorenulls=True).over(by_dealer), F.lit("Unknown")),
    )
    # try_to_timestamp returns null for impossible dates instead of failing when ANSI mode is on.
    sale_date = F.expr("try_to_timestamp(format_string('%04d-%02d-%02d', Year, Month, Day), 'yyyy-MM-dd')")
    df = (
        df.withColumn("Sale_Date", sale_date.cast("date"))
        .withColumn("Model_Category", F.split("Model_ID", "-").getItem(0))
        .withColumn(
            "Revenue_Per_Unit",
            F.when(F.col("Units_Sold") > 0, F.round(F.col("Revenue") / F.col("Units_Sold"), 2)),
        )
    )
    return df.dropDuplicates()


def dimension_increment(
    source: DataFrame,
    existing: DataFrame | None,
    business_key: str,
    attributes: list[str],
    surrogate_key: str,
) -> DataFrame:
    """Rows to MERGE into a type-1 slowly changing dimension.

    Returns one row per business key in `source`, with its surrogate key: the existing one when the key is
    already in the dimension (so a MERGE updates its attributes in place), or a new one numbered after the
    current maximum. `existing` is None on the first load.
    """
    incoming = source.select(business_key, *attributes).dropna(subset=[business_key]).dropDuplicates([business_key])
    if existing is None:
        max_key = 0
        matched = incoming.withColumn(surrogate_key, F.lit(None).cast("long"))
    else:
        max_key = existing.agg(F.coalesce(F.max(surrogate_key), F.lit(0))).first()[0]
        matched = incoming.join(existing.select(business_key, surrogate_key), business_key, "left")

    new_rows = matched.filter(F.col(surrogate_key).isNull())
    order = Window.orderBy(business_key)
    new_rows = new_rows.withColumn(surrogate_key, (F.row_number().over(order) + F.lit(max_key)).cast("long"))
    old_rows = matched.filter(F.col(surrogate_key).isNotNull())
    return old_rows.unionByName(new_rows).select(surrogate_key, business_key, *attributes)


def build_fact(
    silver: DataFrame,
    dim_branch: DataFrame,
    dim_dealer: DataFrame,
    dim_model: DataFrame,
    dim_date: DataFrame,
) -> DataFrame:
    """Sales fact at the grain of the source row, with the surrogate key of each dimension.

    A row whose dimension member is missing (for example an invalid date) gets the unknown key -1 instead
    of being dropped, so revenue totals always match the source.
    """
    fact = (
        silver.join(dim_branch.select("Branch_ID", "dim_branch_key"), "Branch_ID", "left")
        .join(dim_dealer.select("Dealer_ID", "dim_dealer_key"), "Dealer_ID", "left")
        .join(dim_model.select("Model_ID", "dim_model_key"), "Model_ID", "left")
        .join(dim_date.select("Sale_Date", "dim_date_key"), "Sale_Date", "left")
    )
    keys = ["dim_branch_key", "dim_dealer_key", "dim_model_key", "dim_date_key"]
    for k in keys:
        fact = fact.withColumn(k, F.coalesce(F.col(k), F.lit(UNKNOWN_KEY)).cast("long"))
    return fact.select(*keys, "Date_ID", "Revenue", "Units_Sold", "Revenue_Per_Unit")


def date_attributes(silver: DataFrame) -> DataFrame:
    """Calendar attributes for every distinct valid Sale_Date."""
    return (
        silver.select("Sale_Date").dropna().dropDuplicates()
        .withColumn("Year", F.year("Sale_Date"))
        .withColumn("Quarter", F.quarter("Sale_Date"))
        .withColumn("Month", F.month("Sale_Date"))
        .withColumn("Month_Name", F.date_format("Sale_Date", "MMMM"))
        .withColumn("Day", F.dayofmonth("Sale_Date"))
        .withColumn("Weekday", F.date_format("Sale_Date", "EEEE"))
    )


def with_unknown_member(dimension: DataFrame, surrogate_key: str) -> DataFrame:
    """Adds the row with key -1 that fact rows point to when their member is missing."""
    spark = dimension.sparkSession
    row = {f.name: None for f in dimension.schema.fields}
    row[surrogate_key] = UNKNOWN_KEY
    schema = dimension.schema
    unknown = spark.createDataFrame([tuple(row[f.name] for f in schema.fields)],
                                    schema.__class__([f.__class__(f.name, f.dataType, True) for f in schema.fields]))
    return dimension.unionByName(unknown)
