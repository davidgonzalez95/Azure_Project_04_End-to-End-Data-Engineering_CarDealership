from pyspark.sql import functions as F

from lib.transformations import UNKNOWN_KEY, build_fact, date_attributes, dimension_increment, to_silver


def test_silver_keeps_every_row_and_revenue(bronze):
    silver = to_silver(bronze)
    assert silver.count() == bronze.count() == 1853
    total = bronze.agg(F.sum(F.col("Revenue").cast("long"))).first()[0]
    assert silver.agg(F.sum("Revenue")).first()[0] == total


def test_silver_fills_dealer_names_and_flags_bad_dates(bronze):
    silver = to_silver(bronze)
    assert silver.filter(F.col("DealerName").isNull()).count() == 0
    bad = silver.filter(F.col("Sale_Date").isNull())
    assert bad.count() == 1  # the source has 29-02-2019, a date that does not exist
    assert bad.filter(F.col("Year").isNull()).count() == 0


def test_silver_derived_columns(spark):
    row = ("BR1", "D1", "BMW-M1", "1000", "4", "DT1", "29", "2", "2020", " A ", None, "BMW")
    df = spark.createDataFrame([row], "Branch_ID string, Dealer_ID string, Model_ID string, Revenue string, "
                               "Units_Sold string, Date_ID string, Day string, Month string, Year string, "
                               "BranchName string, DealerName string, Product_Name string")
    r = to_silver(df).first()
    assert r.Model_Category == "BMW"
    assert r.Revenue_Per_Unit == 250.0
    assert str(r.Sale_Date) == "2020-02-29"
    assert r.BranchName == "A"
    assert r.DealerName == "Unknown"


def test_dimension_increment_keeps_old_keys_and_numbers_new_ones(spark):
    first = spark.createDataFrame([("A", "x"), ("B", "y")], "id string, name string")
    dim = dimension_increment(first, None, "id", ["name"], "sk")
    assert sorted((r.id, r.sk) for r in dim.collect()) == [("A", 1), ("B", 2)]

    second = spark.createDataFrame([("B", "y2"), ("C", "z")], "id string, name string")
    inc = {r.id: (r.sk, r.name) for r in dimension_increment(second, dim, "id", ["name"], "sk").collect()}
    assert inc == {"B": (2, "y2"), "C": (3, "z")}


def test_fact_matches_source_and_uses_unknown_key(bronze):
    silver = to_silver(bronze)
    dims = {}
    for name, bk, attrs in [("branch", "Branch_ID", ["BranchName"]), ("dealer", "Dealer_ID", ["DealerName"]),
                            ("model", "Model_ID", ["Model_Category", "Product_Name"])]:
        dims[name] = dimension_increment(silver, None, bk, attrs, f"dim_{name}_key")
    dim_date = dimension_increment(date_attributes(silver), None, "Sale_Date",
                                   ["Year", "Quarter", "Month", "Month_Name", "Day", "Weekday"], "dim_date_key")
    fact = build_fact(silver, dims["branch"], dims["dealer"], dims["model"], dim_date)
    assert fact.count() == silver.count()
    assert fact.agg(F.sum("Revenue")).first()[0] == silver.agg(F.sum("Revenue")).first()[0]
    assert fact.filter(F.col("dim_date_key") == UNKNOWN_KEY).count() == 1
    for k in ["dim_branch_key", "dim_dealer_key", "dim_model_key"]:
        assert fact.filter(F.col(k) == UNKNOWN_KEY).count() == 0


def test_incremental_file_adds_new_members(bronze, spark):
    silver = to_silver(bronze)
    initial = silver.filter(F.col("Date_ID") <= "DT01245")
    increment = silver.filter(F.col("Date_ID") > "DT01245")
    dim = dimension_increment(initial, None, "Model_ID", ["Model_Category", "Product_Name"], "dim_model_key")
    new = dimension_increment(increment, dim, "Model_ID", ["Model_Category", "Product_Name"], "dim_model_key")
    max_before = dim.agg(F.max("dim_model_key")).first()[0]
    surprise = new.filter(F.col("Model_ID") == "ZYXM13").first()
    assert surprise.dim_model_key > max_before


def test_unknown_member_is_added_once(spark):
    from lib.transformations import with_unknown_member

    dim = dimension_increment(spark.createDataFrame([("A", "x")], "id string, name string"), None, "id", ["name"], "sk")
    rows = {r.sk: (r.id, r.name) for r in with_unknown_member(dim, "sk").collect()}
    assert rows == {1: ("A", "x"), UNKNOWN_KEY: (None, None)}
