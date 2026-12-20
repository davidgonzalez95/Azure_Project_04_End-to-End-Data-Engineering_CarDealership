import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Databricks"))
DATA = os.path.join(os.path.dirname(__file__), "..", "Data")


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]")
        .appName("car-dealership-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture(scope="session")
def bronze(spark):
    def read(name):
        return spark.read.option("header", True).option("encoding", "UTF-8").csv(os.path.join(DATA, name))

    return read("SalesData.csv").unionByName(read("IncrementalSales.csv"))
