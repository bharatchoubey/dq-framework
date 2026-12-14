import pytest

from dq_framework import SinkError
from dq_framework.core.models import ResultsSpec
from dq_framework.core.result import DQResult, Metric, RuleOutcome, RuleResults
from dq_framework.spark.sinks import NoopSink, PathSink, TableSink, build_sink

pytestmark = pytest.mark.integration


def make_result(with_metrics=True):
    outcomes = [
        RuleOutcome("deequ", "core", "error", "CompletenessConstraint(...)", True, rule_id="BR-1"),
        RuleOutcome(
            "custom_sql",
            "no_test_orders",
            "warning",
            "SELECT COUNT(*) FROM {table}",
            False,
            message="Value: 1.0 does not meet the assertion '== 0'",
            filter="region = 'US'",
        ),
    ]
    metrics = [Metric("Dataset", "*", "Size", 7.0)] if with_metrics else []
    return DQResult.from_rule_results(
        "orders", "sales_db.orders", [RuleResults(outcomes, metrics)], tags={"team": "sales"}
    )


def test_as_dataframes_uses_fixed_schemas(spark):
    checks_df, metrics_df = make_result().as_dataframes(spark)

    assert checks_df.columns == [
        "run_id",
        "run_ts",
        "run_date",
        "dataset",
        "source_ref",
        "rule_source",
        "check_name",
        "level",
        "rule_id",
        "rule_description",
        "constraint",
        "status",
        "message",
        "effective_filter",
        "tags",
    ]
    assert [row.status for row in checks_df.collect()] == ["passed", "failed"]
    assert metrics_df.collect()[0].value == 7.0
    assert dict(checks_df.first().tags) == {"team": "sales"}


def test_as_dataframes_defaults_to_the_active_session(spark):
    checks_df, _ = make_result().as_dataframes()

    assert checks_df.count() == 2


def test_table_sink_creates_then_appends(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS dq_results")
    sink = TableSink(spark, "dq_results")

    sink.write(make_result())
    sink.write(make_result())

    assert spark.table("dq_results.dq_check_results").count() == 4
    assert spark.table("dq_results.dq_metrics").count() == 2
    partition_columns = [
        c.name for c in spark.catalog.listColumns("dq_results.dq_check_results") if c.isPartition
    ]
    assert partition_columns == ["run_date"]


def test_table_sink_can_use_an_external_location(spark, tmp_path):
    spark.sql("CREATE DATABASE IF NOT EXISTS dq_external")
    TableSink(spark, "dq_external", path=str(tmp_path)).write(make_result())

    assert (tmp_path / "dq_check_results").is_dir()
    assert spark.table("dq_external.dq_check_results").count() == 2


def test_path_sink_writes_readable_partitioned_data(spark, tmp_path):
    PathSink(spark, str(tmp_path)).write(make_result())

    checks = spark.read.parquet(str(tmp_path / "dq_check_results"))
    assert checks.count() == 2
    assert "run_date" in checks.columns
    assert spark.read.parquet(str(tmp_path / "dq_metrics")).count() == 1


def test_no_metrics_means_no_metrics_dataset(spark, tmp_path):
    PathSink(spark, str(tmp_path)).write(make_result(with_metrics=False))

    assert (tmp_path / "dq_check_results").is_dir()
    assert not (tmp_path / "dq_metrics").exists()


def test_write_failures_are_sink_errors(spark, tmp_path):
    sink = PathSink(spark, str(tmp_path), format="no_such_format")

    with pytest.raises(SinkError, match=f"cannot write DQ results to {tmp_path}/dq_check_results"):
        sink.write(make_result())


def test_build_sink_follows_the_results_config(spark):
    assert isinstance(build_sink(spark, ResultsSpec()), NoopSink)
    assert isinstance(build_sink(spark, ResultsSpec(sink="path", path="/tmp/x")), PathSink)
    table_sink = build_sink(
        spark, ResultsSpec(sink="table", table_namespace="dq", format="delta", path="s3://b/dq")
    )
    assert isinstance(table_sink, TableSink)
    assert (table_sink.namespace, table_sink.format, table_sink.path) == (
        "dq",
        "delta",
        "s3://b/dq",
    )
