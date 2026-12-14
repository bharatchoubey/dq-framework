from pathlib import Path

import pytest

from dq_framework import ConfigError
from dq_framework.core.config import parse_config
from dq_framework.spark.checks import run_deequ_checks
from dq_framework.spark.deequ_setup import ensure_deequ_ready

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def deequ_ready(spark):
    ensure_deequ_ready(spark)


def config_with(repository, *rules, checks=()):
    return parse_config(
        {
            "version": 1,
            "dataset": {"name": "orders"},
            "results": {"metrics_repository": str(repository)},
            "tags": {"team": "sales"},
            "checks": list(checks),
            "anomaly_detection": list(rules),
        }
    )


SIZE_DROP = {
    "rule_id": "AN-1",
    "level": "error",
    "metric": "size",
    "strategy": "relative_rate_of_change",
    "max_rate_decrease": 0.8,
}


def only_outcome(results):
    (outcome,) = results.outcomes
    return outcome


def test_first_run_passes_and_starts_the_history(spark, orders_df, tmp_path):
    config = config_with(tmp_path, SIZE_DROP)

    outcome = only_outcome(run_deequ_checks(spark, orders_df, config))

    assert outcome.passed
    assert outcome.message == "No history yet: this run's metrics are the first data point."
    assert outcome.source == "anomaly"
    assert outcome.check_name == "size anomaly"
    assert Path(tmp_path, "orders", "metrics.json").exists()


def test_a_sharp_drop_is_flagged_after_a_normal_run(spark, orders_df, tmp_path):
    config = config_with(tmp_path, SIZE_DROP)

    run_deequ_checks(spark, orders_df, config)
    steady = only_outcome(run_deequ_checks(spark, orders_df, config))
    dropped = only_outcome(run_deequ_checks(spark, orders_df.limit(2), config))

    assert steady.passed and steady.message is None
    assert not dropped.passed
    assert dropped.message == "Value: 2.0 does not meet the constraint requirement!"
    assert dropped.level == "error"
    assert dropped.rule_id == "AN-1"


def test_rule_filter_narrows_the_metric(spark, orders_df, tmp_path):
    rule = {
        "metric": "completeness",
        "column": "country",
        "strategy": "simple_threshold",
        "lower_bound": 1,
        "upper_bound": 1,
        "filter": "region = 'US'",
    }
    config = config_with(tmp_path, rule)

    run_deequ_checks(spark, orders_df, config)
    outcome = only_outcome(run_deequ_checks(spark, orders_df, config))

    assert outcome.passed
    assert outcome.filter == "region = 'US'"
    assert outcome.check_name == "completeness(country) anomaly"


def test_anomaly_rules_and_checks_run_together(spark, orders_df, tmp_path):
    check = {
        "name": "core",
        "constraints": [{"rule_id": "BR-1", "type": "is_unique", "column": "order_id"}],
    }
    config = config_with(tmp_path, SIZE_DROP, checks=[check])

    results = run_deequ_checks(spark, orders_df, config)

    assert [(o.source, o.rule_id) for o in results.outcomes] == [
        ("deequ", "BR-1"),
        ("anomaly", "AN-1"),
    ]
    assert all(o.passed for o in results.outcomes)


def test_bad_anomaly_rules_fail_before_running(spark, orders_df, tmp_path):
    config = config_with(
        tmp_path,
        {"metric": "completeness", "column": "countryy", "strategy": "batch_normal"},
        {"metric": "size", "strategy": "batch_normal", "filter": "colour = 'red'"},
    )

    with pytest.raises(ConfigError) as excinfo:
        run_deequ_checks(spark, orders_df, config)

    problems = excinfo.value.problems
    assert problems[0] == (
        "anomaly_detection[0]: column 'countryy' does not exist in the dataset "
        "(did you mean 'country'?)"
    )
    assert problems[1].startswith("anomaly_detection[1].filter: [UNRESOLVED_COLUMN")
    assert not Path(tmp_path, "orders").exists()


def test_checks_alone_still_save_history_when_a_repository_is_set(spark, orders_df, tmp_path):
    check = {"name": "core", "constraints": [{"type": "has_size", "assertion": "> 0"}]}

    run_deequ_checks(spark, orders_df, config_with(tmp_path, checks=[check]))

    assert Path(tmp_path, "orders", "metrics.json").exists()
