import pytest

from dq_framework import ConfigError, SourceError
from dq_framework.core.models import Dataset, SourceSpec
from dq_framework.spark.reading import (
    _read_text_with_spark,
    describe_source,
    filter_problems,
    load_dataset,
    read_config_text,
)

pytestmark = pytest.mark.integration


def table_dataset(table="sales_db.orders", filters=None):
    return Dataset(name="orders", source=SourceSpec(type="table", table=table), filters=filters)


def test_reads_a_catalog_table(spark, orders_table):
    df = load_dataset(spark, table_dataset(orders_table))

    assert df.count() == 7


def test_reads_a_parquet_path(spark, orders_parquet_path):
    dataset = Dataset(
        name="orders",
        source=SourceSpec(type="path", path=orders_parquet_path, format="parquet"),
    )

    assert load_dataset(spark, dataset).count() == 7


def test_passed_dataframe_is_used_instead_of_the_source(spark, orders_df):
    dataset = table_dataset(table="does_not.exist")

    assert load_dataset(spark, dataset, df=orders_df.limit(2)).count() == 2


def test_dataset_filter_supports_lists_groups_or_and_in(spark, orders_table):
    filters = [
        "dt = DATE'2026-12-05'",
        {"any": ["region IN ('US')", "region = 'EU' AND country NOT IN ('UK')"]},
    ]

    df = load_dataset(spark, table_dataset(orders_table, filters))

    assert sorted(row.order_id for row in df.collect()) == [1, 2, 3]


def test_not_in_filter_excludes_null_rows(spark, orders_table):
    df = load_dataset(spark, table_dataset(orders_table, "status NOT IN ('TEST')"))

    order_ids = {row.order_id for row in df.collect()}
    assert 6 not in order_ids  # status is NULL
    assert order_ids == {1, 2, 4, 5, 7}


def test_unknown_column_in_filter_is_a_config_error(spark, orders_table):
    with pytest.raises(ConfigError) as excinfo:
        load_dataset(spark, table_dataset(orders_table, "regon = 'US'"))

    problem = excinfo.value.problems[0]
    assert problem.startswith("dataset.filters: ")
    assert "regon" in problem


def test_sql_syntax_error_in_filter_is_a_config_error(spark, orders_table):
    with pytest.raises(ConfigError, match="dataset.filters: "):
        load_dataset(spark, table_dataset(orders_table, "region IN ('US'"))


def test_filter_problems_reports_every_bad_filter(orders_df):
    problems = filter_problems(
        orders_df,
        {
            "checks[0].constraints[0].filter": "region = 'US'",
            "checks[0].constraints[1].filter": "colour = 'red'",
            "checks[1].constraints[0].filter": "amount >",
        },
    )

    locations = [problem.split(":")[0] for problem in problems]
    assert locations == ["checks[0].constraints[1].filter", "checks[1].constraints[0].filter"]


def test_missing_table_is_a_source_error(spark):
    with pytest.raises(SourceError, match="cannot read dataset 'orders' from sales_db.missing"):
        load_dataset(spark, table_dataset(table="sales_db.missing"))


def test_dataset_without_source_needs_a_dataframe(spark):
    with pytest.raises(ConfigError, match="dataset.source: is required unless"):
        load_dataset(spark, Dataset(name="orders"))


def test_describe_source_labels():
    assert describe_source(table_dataset()) == "sales_db.orders"
    path_dataset = Dataset(
        name="orders", source=SourceSpec(type="path", path="s3://lake/orders", format="delta")
    )
    assert describe_source(path_dataset) == "delta:s3://lake/orders"
    assert describe_source(table_dataset(), df=object()) == "dataframe"


def test_read_config_text_from_local_path(spark, tmp_path):
    path = tmp_path / "orders.yaml"
    path.write_text("version: 1\n")

    assert read_config_text(spark, str(path)) == "version: 1\n"
    assert read_config_text(spark, f"file://{path}") == "version: 1\n"


def test_spark_reads_the_whole_config_file(spark, tmp_path):
    path = tmp_path / "orders.yaml"
    path.write_text("version: 1\ndataset:\n  name: orders\n")

    assert _read_text_with_spark(spark, str(path)) == "version: 1\ndataset:\n  name: orders\n"


def test_missing_remote_config_is_a_config_error(spark, tmp_path):
    with pytest.raises(ConfigError, match="cannot read config file"):
        _read_text_with_spark(spark, str(tmp_path / "missing.yaml"))
