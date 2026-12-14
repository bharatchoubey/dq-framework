"""Run custom SQL rules: queries that return one number, compared against an assertion.

In each query, `{table}` refers to the dataset being checked, with the dataset filter applied.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING

from dq_framework.core.assertions import parse_assertion
from dq_framework.core.filters import filter_to_sql
from dq_framework.core.models import CustomSqlRule, DQConfig
from dq_framework.core.result import Metric, RuleOutcome, RuleResults
from dq_framework.errors import ConfigError
from dq_framework.spark.reading import short_error

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def run_custom_sql(spark: SparkSession, df: DataFrame, config: DQConfig) -> RuleResults:
    """Evaluate every rule in `config.custom_sql` against `df` (already filtered)."""
    if not config.custom_sql:
        return RuleResults()

    dataset_filter = filter_to_sql(config.dataset.filters)
    outcomes, metrics = [], []
    with _temp_view(spark, df) as view:
        problems = _problems(spark, view, config)
        if problems:
            raise ConfigError(problems)
        for rule in config.custom_sql:
            outcome, value = _evaluate(spark, view, rule, dataset_filter)
            outcomes.append(outcome)
            if value is not None:
                metrics.append(
                    Metric(entity="CustomSql", instance=rule.name, name="Value", value=value)
                )
    return RuleResults(outcomes=outcomes, metrics=metrics)


def custom_sql_problems(spark: SparkSession, df: DataFrame, config: DQConfig) -> list[str]:
    """Everything wrong with `config.custom_sql` for this DataFrame, found without running it."""
    if not config.custom_sql:
        return []
    with _temp_view(spark, df) as view:
        return _problems(spark, view, config)


def _problems(spark: SparkSession, view: str, config: DQConfig) -> list[str]:
    problems = []
    for index, rule in enumerate(config.custom_sql):
        problem = _query_problem(spark, _render(rule.sql, view))
        if problem:
            problems.append(f"custom_sql[{index}].sql: {problem}")
    return problems


def _query_problem(spark: SparkSession, sql: str) -> str | None:
    from pyspark.errors import PySparkException
    from pyspark.sql.types import NumericType

    # spark.sql() runs DDL and DML statements immediately, so only allow queries.
    if not sql.lstrip().lower().startswith(("select", "with")):
        return "must be a SELECT query (or start with WITH)"
    try:
        fields = spark.sql(sql).schema.fields
    except PySparkException as exc:
        return short_error(exc)
    if len(fields) != 1 or not isinstance(fields[0].dataType, NumericType):
        got = ", ".join(f"{field.name} {field.dataType.simpleString()}" for field in fields)
        return f"must return exactly one numeric column; got: {got}"
    return None


def _evaluate(
    spark: SparkSession, view: str, rule: CustomSqlRule, dataset_filter: str | None
) -> tuple[RuleOutcome, float | None]:
    assertion = parse_assertion(rule.assertion)
    value, error = _single_value(spark, _render(rule.sql, view))

    message: str | None
    if value is None:
        passed, message = False, error
    else:
        passed = assertion(value)
        message = (
            None if passed else f"Value: {value} does not meet the assertion '{rule.assertion}'"
        )

    outcome = RuleOutcome(
        source="custom_sql",
        check_name=rule.name,
        level=rule.level,
        constraint=rule.sql,
        passed=passed,
        message=message,
        rule_id=rule.rule_id,
        description=rule.description,
        filter=dataset_filter,
    )
    return outcome, value


def _single_value(spark: SparkSession, sql: str) -> tuple[float, None] | tuple[None, str]:
    from py4j.protocol import Py4JJavaError
    from pyspark.errors import PySparkException

    try:
        rows = spark.sql(sql).limit(2).collect()
    except (PySparkException, Py4JJavaError) as exc:
        return None, f"query failed: {short_error(exc)}"
    if not rows:
        return None, "query returned no rows; it must return exactly one"
    if len(rows) > 1:
        return None, "query returned more than one row; it must return exactly one"
    if rows[0][0] is None:
        return None, "query returned NULL"
    return float(rows[0][0]), None


def _render(sql: str, view: str) -> str:
    return sql.replace("{table}", view)


@contextmanager
def _temp_view(spark: SparkSession, df: DataFrame) -> Iterator[str]:
    name = f"dq_view_{uuid.uuid4().hex}"
    df.createOrReplaceTempView(name)
    try:
        yield name
    finally:
        spark.catalog.dropTempView(name)
