import pytest

from dq_framework.core.config import parse_config
from dq_framework.spark.anomaly import anomaly_problems, metrics_repository_path


def config_with(*rules, repository="s3://bucket/dq/metrics/"):
    return parse_config(
        {
            "version": 1,
            "dataset": {"name": "orders"},
            "results": {"metrics_repository": repository},
            "anomaly_detection": list(rules),
        }
    )


def test_valid_rules_have_no_problems():
    config = config_with(
        {"metric": "size", "strategy": "relative_rate_of_change", "max_rate_decrease": 0.8},
        {
            "metric": "completeness",
            "column": "email",
            "strategy": "absolute_change",
            "max_rate_decrease": -0.05,
            "order": 1,
        },
        {
            "metric": "mean",
            "column": "amount",
            "strategy": "simple_threshold",
            "lower_bound": 1,
            "upper_bound": 50,
        },
        {"metric": "sum", "column": "amount", "strategy": "batch_normal"},
        {
            "metric": "max",
            "column": "amount",
            "strategy": "online_normal",
            "upper_deviation_factor": 2,
        },
    )

    assert anomaly_problems(config) == []


def test_unknown_metric_and_strategy_suggest_the_closest_name():
    config = config_with({"metric": "sizes", "strategy": "relative_rate_change"})

    assert anomaly_problems(config) == [
        "anomaly_detection[0].metric: unknown metric 'sizes' (did you mean 'size'?)",
        "anomaly_detection[0].strategy: unknown strategy 'relative_rate_change' "
        "(did you mean 'relative_rate_of_change'?)",
    ]


def test_column_is_required_by_column_metrics_and_rejected_by_size():
    config = config_with(
        {"metric": "completeness", "strategy": "batch_normal"},
        {"metric": "size", "column": "email", "strategy": "batch_normal"},
    )

    assert anomaly_problems(config) == [
        "anomaly_detection[0].column: is required for metric 'completeness'",
        "anomaly_detection[1].column: is not used by metric 'size'; remove it",
    ]


def test_strategy_settings_are_checked():
    config = config_with(
        {"metric": "size", "strategy": "simple_threshold", "lower_bound": 1},
        {"metric": "size", "strategy": "relative_rate_of_change", "max_rate_decrese": 0.8},
    )

    assert anomaly_problems(config) == [
        "anomaly_detection[0].upper_bound: is required for strategy 'simple_threshold'",
        "anomaly_detection[1].max_rate_decrese: is not a setting of strategy "
        "'relative_rate_of_change' (did you mean 'max_rate_decrease'?)",
        "anomaly_detection[1]: set max_rate_decrease, max_rate_increase, or both",
    ]


def test_unknown_columns_are_reported_when_columns_are_given():
    config = config_with({"metric": "completeness", "column": "emial", "strategy": "batch_normal"})

    assert anomaly_problems(config, columns=["order_id", "email"]) == [
        "anomaly_detection[0]: column 'emial' does not exist in the dataset (did you mean 'email'?)"
    ]


@pytest.mark.parametrize("repository", ["s3://bucket/dq/metrics", "s3://bucket/dq/metrics/"])
def test_each_dataset_gets_its_own_metrics_file(repository):
    config = config_with({"metric": "size", "strategy": "batch_normal"}, repository=repository)

    assert metrics_repository_path(config) == "s3://bucket/dq/metrics/orders/metrics.json"
