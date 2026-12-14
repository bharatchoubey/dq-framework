"""Anomaly checks: compare a metric (e.g. today's row count) with its history.

History lives in a Deequ FileSystemMetricsRepository, one JSON file per dataset. Every run
appends its metrics, so the history grows by one point per run.
"""

from __future__ import annotations

import difflib
import time
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from dq_framework.core.filters import combine_filters, filter_to_sql
from dq_framework.core.models import AnomalyRule, DQConfig
from dq_framework.core.result import RuleOutcome

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

# Strategy name -> (required settings, optional settings).
STRATEGIES: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "relative_rate_of_change": ((), ("max_rate_decrease", "max_rate_increase", "order")),
    "absolute_change": ((), ("max_rate_decrease", "max_rate_increase", "order")),
    "simple_threshold": (("lower_bound", "upper_bound"), ()),
    "online_normal": (
        (),
        ("lower_deviation_factor", "upper_deviation_factor", "ignore_start_percentage"),
    ),
    "batch_normal": ((), ("lower_deviation_factor", "upper_deviation_factor")),
}

# Metric name -> whether it needs a column.
METRICS: dict[str, bool] = {
    "size": False,
    "completeness": True,
    "uniqueness": True,
    "distinctness": True,
    "approx_count_distinct": True,
    "min": True,
    "max": True,
    "mean": True,
    "sum": True,
    "standard_deviation": True,
    "min_length": True,
    "max_length": True,
}

_RATE_STRATEGIES = ("relative_rate_of_change", "absolute_change")
_NO_HISTORY = "There have to be previous results in the MetricsRepository"


def anomaly_problems(config: DQConfig, columns: Sequence[str] | None = None) -> list[str]:
    """Check every anomaly rule's metric, strategy and settings, and that its column exists."""
    problems = []
    for index, rule in enumerate(config.anomaly_detection):
        problems += _rule_problems(rule, f"anomaly_detection[{index}]", columns)
    return problems


def metrics_repository_path(config: DQConfig) -> str:
    return (
        f"{str(config.results.metrics_repository).rstrip('/')}/{config.dataset.name}/metrics.json"
    )


def use_metrics_repository(spark: SparkSession, suite: Any, config: DQConfig) -> Any:
    """Save this run's metrics to the repository (and read history from it), if one is set."""
    if not config.results.metrics_repository:
        return suite
    from pydeequ.repository import FileSystemMetricsRepository, ResultKey

    repository = FileSystemMetricsRepository(spark, metrics_repository_path(config))
    key = ResultKey(spark, int(time.time() * 1000), dict(config.tags))
    return suite.useRepository(repository).saveOrAppendResult(key)


def add_anomaly_checks(spark: SparkSession, suite: Any, config: DQConfig) -> Any:
    """Add one anomaly check per rule. The suite must already use a metrics repository."""
    jvm: Any = spark._jvm
    for index, rule in enumerate(config.anomaly_detection):
        strategy = _build_strategy(rule)
        analyzer = _build_analyzer(rule)
        strategy._set_jvm(jvm)
        analyzer._set_jvm(jvm)
        # pydeequ's addAnomalyCheck refuses a check config, which we need to set the level and
        # give each check a unique name, so the call goes to the Deequ builder directly.
        suite._VerificationRunBuilder.addAnomalyCheck(
            strategy._anomaly_jvm,
            analyzer._analyzer_jvm,
            jvm.scala.Option.apply(_check_config(jvm, rule, anomaly_check_name(index))),
        )
    return suite


def anomaly_check_name(index: int) -> str:
    return f"anomaly_detection[{index}]"


def anomaly_outcomes(
    config: DQConfig, rows_by_check: Mapping[str, list[dict[str, Any]]], dataset_filter: str | None
) -> list[RuleOutcome]:
    """Turn Deequ's anomaly check rows into RuleOutcomes, one per anomaly rule."""
    outcomes = []
    for index, rule in enumerate(config.anomaly_detection):
        (row,) = rows_by_check[anomaly_check_name(index)]
        passed = row["constraint_status"] == "Success"
        message = row["constraint_message"] or None
        if not passed and message and _NO_HISTORY in message:
            passed, message = True, "No history yet: this run's metrics are the first data point."
        outcomes.append(
            RuleOutcome(
                source="anomaly",
                check_name=_label(rule),
                level=rule.level,
                constraint=row["constraint"],
                passed=passed,
                message=message,
                rule_id=rule.rule_id,
                description=rule.description,
                filter=combine_filters(dataset_filter, filter_to_sql(rule.filter)),
            )
        )
    return outcomes


def _rule_problems(rule: AnomalyRule, path: str, columns: Sequence[str] | None) -> list[str]:
    problems = []
    if rule.metric and rule.metric not in METRICS:
        problems.append(
            f"{path}.metric: unknown metric '{rule.metric}'{_did_you_mean(rule.metric, METRICS)}"
        )
    elif METRICS.get(rule.metric) and not rule.column:
        problems.append(f"{path}.column: is required for metric '{rule.metric}'")
    elif rule.metric == "size" and rule.column:
        problems.append(f"{path}.column: is not used by metric 'size'; remove it")

    if columns is not None and rule.column:
        available = {column.lower() for column in columns}
        if rule.column.split(".")[0].strip("`").lower() not in available:
            problems.append(
                f"{path}: column '{rule.column}' does not exist in the dataset"
                f"{_did_you_mean(rule.column, columns)}"
            )

    if rule.strategy and rule.strategy not in STRATEGIES:
        hint = _did_you_mean(rule.strategy, STRATEGIES)
        return [*problems, f"{path}.strategy: unknown strategy '{rule.strategy}'{hint}"]
    if not rule.strategy:
        return problems  # already reported as missing when the config was parsed

    required, optional = STRATEGIES[rule.strategy]
    problems += [
        f"{path}.{name}: is required for strategy '{rule.strategy}'"
        for name in required
        if name not in rule.params
    ]
    for name in sorted(set(rule.params) - {*required, *optional}):
        hint = _did_you_mean(name, {*required, *optional})
        problems.append(f"{path}.{name}: is not a setting of strategy '{rule.strategy}'{hint}")
    if rule.strategy in _RATE_STRATEGIES and not {"max_rate_decrease", "max_rate_increase"} & set(
        rule.params
    ):
        problems.append(f"{path}: set max_rate_decrease, max_rate_increase, or both")
    return problems


def _build_strategy(rule: AnomalyRule) -> Any:
    from pydeequ import anomaly_detection as strategies

    p = rule.params
    order = int(p.get("order", 1))
    builders = {
        "relative_rate_of_change": lambda: strategies.RelativeRateOfChangeStrategy(
            p.get("max_rate_decrease"), p.get("max_rate_increase"), order
        ),
        "absolute_change": lambda: strategies.AbsoluteChangeStrategy(
            p.get("max_rate_decrease"), p.get("max_rate_increase"), order
        ),
        "simple_threshold": lambda: strategies.SimpleThresholdStrategy(
            p["lower_bound"], p["upper_bound"]
        ),
        "online_normal": lambda: strategies.OnlineNormalStrategy(
            p.get("lower_deviation_factor", 3.0),
            p.get("upper_deviation_factor", 3.0),
            p.get("ignore_start_percentage", 0.1),
        ),
        "batch_normal": lambda: strategies.BatchNormalStrategy(
            p.get("lower_deviation_factor", 3.0), p.get("upper_deviation_factor", 3.0)
        ),
    }
    return builders[rule.strategy]()


def _build_analyzer(rule: AnomalyRule) -> Any:
    from pydeequ import analyzers

    column, where = rule.column, filter_to_sql(rule.filter)
    builders = {
        "size": lambda: analyzers.Size(where=where),
        "completeness": lambda: analyzers.Completeness(column, where=where),
        "uniqueness": lambda: analyzers.Uniqueness([column], where=where),
        "distinctness": lambda: analyzers.Distinctness([column], where=where),
        "approx_count_distinct": lambda: analyzers.ApproxCountDistinct(column, where=where),
        "min": lambda: analyzers.Minimum(column, where=where),
        "max": lambda: analyzers.Maximum(column, where=where),
        "mean": lambda: analyzers.Mean(column, where=where),
        "sum": lambda: analyzers.Sum(column, where=where),
        "standard_deviation": lambda: analyzers.StandardDeviation(column, where=where),
        "min_length": lambda: analyzers.MinLength(column, where=where),
        "max_length": lambda: analyzers.MaxLength(column, where=where),
    }
    return builders[rule.metric]()


def _check_config(jvm: Any, rule: AnomalyRule, name: str) -> Any:
    config_class = jvm.com.amazon.deequ.AnomalyCheckConfig
    level = jvm.com.amazon.deequ.checks.CheckLevel
    return config_class(
        level.Error() if rule.level == "error" else level.Warning(),
        name,
        getattr(config_class, "apply$default$3")(),  # no tag filter: use all history
        getattr(config_class, "apply$default$4")(),  # no start date
        getattr(config_class, "apply$default$5")(),  # no end date
    )


def _label(rule: AnomalyRule) -> str:
    metric = f"{rule.metric}({rule.column})" if rule.column else rule.metric
    return f"{metric} anomaly"


def _did_you_mean(name: str, options: Any) -> str:
    close = difflib.get_close_matches(name, sorted(options), n=1)
    return f" (did you mean '{close[0]}'?)" if close else ""
