"""Run the configured Deequ checks and anomaly checks on a DataFrame in a single pass."""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING, Any

from dq_framework.core.filters import combine_filters, filter_to_sql
from dq_framework.core.models import DQConfig
from dq_framework.core.result import Metric, RuleOutcome, RuleResults
from dq_framework.errors import ConfigError
from dq_framework.spark.anomaly import (
    add_anomaly_checks,
    anomaly_outcomes,
    anomaly_problems,
    use_metrics_repository,
)
from dq_framework.spark.constraints import add_constraint, constraint_problems
from dq_framework.spark.deequ_setup import shutdown_callback_server
from dq_framework.spark.reading import filter_problems

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def run_deequ_checks(spark: SparkSession, df: DataFrame, config: DQConfig) -> RuleResults:
    """Run `config.checks` and `config.anomaly_detection` in a single Deequ pass over `df`.

    Call `ensure_deequ_ready(spark)` first. `df` must already have the dataset filter applied.
    """
    if not config.checks and not config.anomaly_detection:
        return RuleResults()
    problems = check_problems(df, config)
    if problems:
        raise ConfigError(problems)

    from pydeequ.checks import Check, CheckLevel
    from pydeequ.verification import VerificationResult, VerificationSuite

    # The repository must be attached first: Deequ only accepts anomaly checks after it.
    suite = use_metrics_repository(spark, VerificationSuite(spark).onData(df), config)
    for check_config in config.checks:
        level = CheckLevel.Error if check_config.level == "error" else CheckLevel.Warning
        check = Check(spark, level, check_config.name)
        for constraint in check_config.constraints:
            check = add_constraint(check, constraint)
        suite.addCheck(check)
    suite = add_anomaly_checks(spark, suite, config)

    try:
        result = suite.run()
    finally:
        shutdown_callback_server(spark)

    check_rows = VerificationResult.checkResultsAsJson(spark, result)
    metric_rows = VerificationResult.successMetricsAsJson(spark, result)
    return RuleResults(
        outcomes=_to_outcomes(config, check_rows),
        metrics=[_to_metric(row) for row in metric_rows],
    )


def check_problems(df: DataFrame, config: DQConfig) -> list[str]:
    """Everything wrong with the checks and anomaly rules for `df`, found without reading data."""
    rule_filters = {
        f"checks[{check_index}].constraints[{index}].filter": str(filter_to_sql(constraint.filter))
        for check_index, check in enumerate(config.checks)
        for index, constraint in enumerate(check.constraints)
        if constraint.filter is not None
    }
    rule_filters |= {
        f"anomaly_detection[{index}].filter": str(filter_to_sql(rule.filter))
        for index, rule in enumerate(config.anomaly_detection)
        if rule.filter is not None
    }
    return (
        constraint_problems(config, columns=df.columns)
        + anomaly_problems(config, columns=df.columns)
        + filter_problems(df, rule_filters)
    )


def _to_outcomes(config: DQConfig, check_rows: list[dict[str, Any]]) -> list[RuleOutcome]:
    # Deequ reports each check's constraints in the order they were added, so they can be
    # matched back to the config by position. Check names are unique (enforced by the config).
    rows_by_check = defaultdict(list)
    for row in check_rows:
        rows_by_check[row["check"]].append(row)

    dataset_filter = filter_to_sql(config.dataset.filters)
    outcomes = []
    for check in config.checks:
        for constraint, row in zip(check.constraints, rows_by_check[check.name], strict=True):
            outcomes.append(
                RuleOutcome(
                    source="deequ",
                    check_name=check.name,
                    level=check.level,
                    constraint=row["constraint"],
                    passed=row["constraint_status"] == "Success",
                    message=row["constraint_message"] or None,
                    rule_id=constraint.rule_id,
                    description=constraint.description,
                    filter=combine_filters(dataset_filter, filter_to_sql(constraint.filter)),
                )
            )
    return outcomes + anomaly_outcomes(config, rows_by_check, dataset_filter)


def _to_metric(row: dict[str, Any]) -> Metric:
    return Metric(
        entity=str(row["entity"]),
        instance=str(row["instance"]),
        name=str(row["name"]),
        value=float(row["value"]),
    )
