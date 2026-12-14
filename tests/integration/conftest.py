import os
import sys
from datetime import date

import pyspark
import pytest
from pyspark.sql import SparkSession

from dq_framework.spark.deequ_setup import deequ_maven_coordinate

ORDERS_COLUMNS = ["order_id", "region", "country", "status", "amount", "dt"]
ORDERS_ROWS = [
    (1, "US", "US", "NEW", 10.0, date(2026, 12, 5)),
    (2, "US", "CA", "SHIPPED", 25.5, date(2026, 12, 5)),
    (3, "EU", "DE", "TEST", 0.0, date(2026, 12, 5)),
    (4, "EU", "UK", "NEW", 99.9, date(2026, 12, 5)),
    (5, "EU", None, "NEW", 12.0, date(2026, 12, 5)),
    (6, "APAC", "IN", None, 7.5, date(2026, 12, 5)),
    (7, "US", "US", "NEW", 3.0, date(2026, 12, 4)),
]


def _with_deequ(builder):
    """Use a local Deequ JAR if DEEQU_JAR is set (offline, or like --extra-jars on Glue)."""
    jar = os.environ.get("DEEQU_JAR")
    if jar:
        return builder.config("spark.jars", jar)
    return builder.config(
        "spark.jars.packages", deequ_maven_coordinate(pyspark.__version__)
    ).config("spark.jars.excludes", "net.sourceforge.f2j:arpack_combined_all")


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    os.environ["PYSPARK_PYTHON"] = sys.executable
    builder = SparkSession.builder.master("local[1]").appName("dq-framework-tests")
    session = (
        _with_deequ(builder)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def orders_df(spark):
    return spark.createDataFrame(ORDERS_ROWS, ORDERS_COLUMNS)


@pytest.fixture(scope="session")
def orders_table(spark, orders_df):
    spark.sql("CREATE DATABASE IF NOT EXISTS sales_db")
    orders_df.write.mode("overwrite").saveAsTable("sales_db.orders")
    return "sales_db.orders"


@pytest.fixture(scope="session")
def orders_parquet_path(orders_df, tmp_path_factory):
    path = str(tmp_path_factory.mktemp("lake") / "orders")
    orders_df.write.mode("overwrite").parquet(path)
    return path
