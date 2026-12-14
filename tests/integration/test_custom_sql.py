import pytest

from dq_framework import ConfigError
from dq_framework.core.config import parse_config
from dq_framework.spark.custom_sql import custom_sql_problems, run_custom_sql

pytestmark = pytest.mark.integration


def config_with(*rules, filters=None):
    dataset = {"name": "orders"}
    if filters:
        dataset["filters"] = filters
    return parse_config({"version": 1, "dataset": dataset, "custom_sql": list(rules)})


def rule(name, sql, assertion, **extra):
    return {"name": name, "sql": sql, "assertion": assertion, **extra}


def test_passing_and_failing_rules(spark, orders_df):
    config = config_with(
        rule("no_negative_amounts", "SELECT COUNT(*) FROM {table} WHERE amount < 0", "== 0"),
        rule(
            "no_test_orders",
            "SELECT COUNT(*) FROM {table} WHERE status = 'TEST'",
            "== 0",
            rule_id="BR-10",
            level="warning",
            description="Test orders must not reach the lake",
        ),
    )

    results = run_custom_sql(spark, orders_df, config)

    passing, failing = results.outcomes
    assert passing.passed and passing.message is None
    assert not failing.passed
    assert failing.message == "Value: 1.0 does not meet the assertion '== 0'"
    assert failing.rule_id == "BR-10"
    assert failing.level == "warning"
    assert failing.source == "custom_sql"
    assert failing.constraint == "SELECT COUNT(*) FROM {table} WHERE status = 'TEST'"


def test_table_means_the_filtered_dataset(spark, orders_df):
    filtered = orders_df.where("region = 'US'")
    config = config_with(
        rule("us_rows", "SELECT COUNT(*) FROM {table}", "== 3"), filters="region = 'US'"
    )

    outcome = run_custom_sql(spark, filtered, config).outcomes[0]

    assert outcome.passed
    assert outcome.filter == "region = 'US'"


def test_each_query_value_is_recorded_as_a_metric(spark, orders_df):
    config = config_with(rule("total_amount", "SELECT SUM(amount) FROM {table}", "> 0"))

    metric = run_custom_sql(spark, orders_df, config).metrics[0]

    assert (metric.entity, metric.instance, metric.name) == ("CustomSql", "total_amount", "Value")
    assert metric.value == pytest.approx(157.9)


def test_queries_that_cannot_work_are_reported_before_any_run(spark, orders_df):
    config = config_with(
        rule("typo", "SELECT COUNT(*) FROM {table} WHERE colour = 'red'", "== 0"),
        rule("text", "SELECT MAX(region) FROM {table}", "== 0"),
        rule("two_columns", "SELECT COUNT(*), SUM(amount) FROM {table}", "== 0"),
        rule("not_a_query", "DROP TABLE sales_db.orders", "== 0"),
    )

    with pytest.raises(ConfigError) as excinfo:
        run_custom_sql(spark, orders_df, config)

    problems = excinfo.value.problems
    assert problems[0].startswith("custom_sql[0].sql: [UNRESOLVED_COLUMN")
    assert problems[1] == (
        "custom_sql[1].sql: must return exactly one numeric column; got: max(region) string"
    )
    assert problems[2] == (
        "custom_sql[2].sql: must return exactly one numeric column; "
        "got: count(1) bigint, sum(amount) double"
    )
    assert problems[3] == "custom_sql[3].sql: must be a SELECT query (or start with WITH)"


def test_custom_sql_problems_can_be_checked_on_their_own(spark, orders_df):
    config = config_with(rule("typo", "SELECT COUNT(*) FROM {table} WHERE colour = 1", "== 0"))

    assert len(custom_sql_problems(spark, orders_df, config)) == 1


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("SELECT order_id FROM {table}", "query returned more than one row"),
        ("SELECT order_id FROM {table} WHERE 1 = 0", "query returned no rows"),
        ("SELECT MAX(amount) FROM {table} WHERE 1 = 0", "query returned NULL"),
        ("SELECT CAST(raise_error('boom') AS INT)", "query failed: "),
    ],
)
def test_queries_that_misbehave_at_runtime_fail_the_rule(spark, orders_df, sql, message):
    outcome = run_custom_sql(spark, orders_df, config_with(rule("odd", sql, "== 0"))).outcomes[0]

    assert not outcome.passed
    assert outcome.message.startswith(message)


def test_with_queries_and_queries_without_table_are_allowed(spark, orders_df):
    config = config_with(
        rule("cte", "WITH t AS (SELECT * FROM {table}) SELECT COUNT(*) FROM t", "== 7"),
        rule("constant", "SELECT 1", "== 1"),
    )

    assert all(o.passed for o in run_custom_sql(spark, orders_df, config).outcomes)


def test_temporary_view_is_removed_afterwards(spark, orders_df):
    run_custom_sql(
        spark, orders_df, config_with(rule("rows", "SELECT COUNT(*) FROM {table}", "> 0"))
    )

    assert not [t for t in spark.catalog.listTables() if t.name.startswith("dq_view_")]


def test_no_rules_means_nothing_to_run(spark, orders_df):
    config = parse_config(
        {
            "version": 1,
            "dataset": {"name": "orders"},
            "checks": [{"name": "c", "constraints": [{"type": "is_complete", "column": "x"}]}],
        }
    )

    assert run_custom_sql(spark, orders_df, config).outcomes == []
