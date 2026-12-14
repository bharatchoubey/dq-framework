import pytest

from dq_framework import ConfigError
from dq_framework.core.config import parse_config
from dq_framework.spark.checks import run_deequ_checks
from dq_framework.spark.deequ_setup import ensure_deequ_ready

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def deequ_ready(spark):
    ensure_deequ_ready(spark)


def config_with(*checks, filters=None):
    dataset = {"name": "orders"}
    if filters:
        dataset["filters"] = filters
    return parse_config({"version": 1, "dataset": dataset, "checks": list(checks)})


def outcomes_by_rule(run):
    return {outcome.rule_id: outcome for outcome in run.outcomes}


def test_every_supported_constraint_runs_against_spark(spark, orders_df):
    config = config_with(
        {
            "name": "all_types",
            "constraints": [
                {"rule_id": "r01", "type": "is_complete", "column": "order_id"},
                {
                    "rule_id": "r02",
                    "type": "has_completeness",
                    "column": "country",
                    "assertion": ">= 0.8",
                },
                {"rule_id": "r03", "type": "is_unique", "column": "order_id"},
                {
                    "rule_id": "r04",
                    "type": "has_uniqueness",
                    "columns": ["order_id", "dt"],
                    "assertion": "== 1",
                },
                {
                    "rule_id": "r05",
                    "type": "has_distinctness",
                    "column": "region",
                    "assertion": "<= 1",
                },
                {"rule_id": "r06", "type": "has_size", "assertion": "== 7"},
                {
                    "rule_id": "r07",
                    "type": "is_contained_in",
                    "column": "region",
                    "values": ["US", "EU", "APAC"],
                },
                {
                    "rule_id": "r08",
                    "type": "has_pattern",
                    "column": "region",
                    "pattern": "^[A-Z]+$",
                },
                {"rule_id": "r09", "type": "satisfies", "expression": "amount >= 0"},
                {"rule_id": "r10", "type": "has_min", "column": "amount", "assertion": ">= 0"},
                {"rule_id": "r11", "type": "has_max", "column": "amount", "assertion": "< 100"},
                {
                    "rule_id": "r12",
                    "type": "has_mean",
                    "column": "amount",
                    "assertion": "between 1 and 50",
                },
                {"rule_id": "r13", "type": "has_sum", "column": "amount", "assertion": "> 100"},
                {
                    "rule_id": "r14",
                    "type": "has_standard_deviation",
                    "column": "amount",
                    "assertion": "> 0",
                },
                {
                    "rule_id": "r15",
                    "type": "has_approx_count_distinct",
                    "column": "region",
                    "assertion": "== 3",
                },
                {
                    "rule_id": "r16",
                    "type": "has_min_length",
                    "column": "region",
                    "assertion": ">= 2",
                },
                {
                    "rule_id": "r17",
                    "type": "has_max_length",
                    "column": "region",
                    "assertion": "<= 4",
                },
                {"rule_id": "r18", "type": "is_non_negative", "column": "amount"},
                {"rule_id": "r19", "type": "is_positive", "column": "order_id"},
                {
                    "rule_id": "r20",
                    "type": "has_data_type",
                    "column": "region",
                    "data_type": "String",
                },
                {
                    "rule_id": "r21",
                    "type": "has_approx_quantile",
                    "column": "amount",
                    "quantile": 0.5,
                    "assertion": "> 0",
                },
            ],
        }
    )

    run = run_deequ_checks(spark, orders_df, config)

    failed = {o.rule_id: o.message for o in run.outcomes if not o.passed}
    assert failed == {}
    assert [o.rule_id for o in run.outcomes] == [f"r{n:02d}" for n in range(1, 22)]


def test_failed_rules_carry_deequ_message_and_level(spark, orders_df):
    config = config_with(
        {
            "name": "strict",
            "constraints": [
                {"rule_id": "BR-1", "type": "is_complete", "column": "country"},
                {"rule_id": "BR-2", "type": "has_size", "assertion": ">= 100"},
            ],
        },
        {
            "name": "soft",
            "level": "warning",
            "constraints": [
                {
                    "rule_id": "BR-3",
                    "type": "is_contained_in",
                    "column": "status",
                    "values": ["NEW"],
                }
            ],
        },
    )

    outcomes = outcomes_by_rule(run_deequ_checks(spark, orders_df, config))

    assert not outcomes["BR-1"].passed
    assert "does not meet the constraint requirement" in outcomes["BR-1"].message
    assert outcomes["BR-1"].level == "error"
    assert not outcomes["BR-2"].passed
    assert not outcomes["BR-3"].passed
    assert outcomes["BR-3"].level == "warning"
    assert outcomes["BR-3"].check_name == "soft"


def test_rule_filter_limits_the_rows_a_rule_checks(spark, orders_df):
    config = config_with(
        {
            "name": "regional",
            "constraints": [
                {"rule_id": "all_rows", "type": "is_complete", "column": "country"},
                {
                    "rule_id": "us_or_apac",
                    "type": "is_complete",
                    "column": "country",
                    "filter": {"any": ["region = 'US'", "region IN ('APAC')"]},
                },
            ],
        }
    )

    outcomes = outcomes_by_rule(run_deequ_checks(spark, orders_df, config))

    assert not outcomes["all_rows"].passed
    assert outcomes["us_or_apac"].passed


def test_effective_filter_combines_dataset_and_rule_filters(spark, orders_df):
    config = config_with(
        {
            "name": "core",
            "constraints": [
                {"rule_id": "a", "type": "is_complete", "column": "order_id"},
                {
                    "rule_id": "b",
                    "type": "is_complete",
                    "column": "order_id",
                    "filter": "region = 'US'",
                },
            ],
        },
        filters="dt = DATE'2026-12-05'",
    )

    outcomes = outcomes_by_rule(run_deequ_checks(spark, orders_df, config))

    assert outcomes["a"].filter == "dt = DATE'2026-12-05'"
    assert outcomes["b"].filter == "(dt = DATE'2026-12-05') AND (region = 'US')"


def test_metrics_are_returned(spark, orders_df):
    config = config_with(
        {"name": "core", "constraints": [{"type": "has_size", "assertion": "> 0"}]}
    )

    run = run_deequ_checks(spark, orders_df, config)

    size = next(m for m in run.metrics if m.name == "Size")
    assert size.value == 7.0
    assert size.entity == "Dataset"


def test_bad_constraints_columns_and_rule_filters_fail_before_running(spark, orders_df):
    config = config_with(
        {
            "name": "core",
            "constraints": [
                {"type": "is_complete", "column": "countryy"},
                {"type": "has_min", "column": "amount"},
                {"type": "is_complete", "column": "region", "filter": "colour = 'red'"},
            ],
        }
    )

    with pytest.raises(ConfigError) as excinfo:
        run_deequ_checks(spark, orders_df, config)

    problems = excinfo.value.problems
    assert problems[:2] == [
        "checks[0].constraints[0]: column 'countryy' does not exist in the dataset "
        "(did you mean 'country'?)",
        "checks[0].constraints[1].assertion: is required for has_min",
    ]
    assert problems[2].startswith("checks[0].constraints[2].filter: [UNRESOLVED_COLUMN")


def test_registered_constraint_types_run_like_built_in_ones(spark, orders_df, monkeypatch):
    from dq_framework.spark import constraints

    monkeypatch.setattr(constraints, "CONSTRAINT_TYPES", dict(constraints.CONSTRAINT_TYPES))
    constraints.register_constraint(
        "has_entropy",
        constraints.ConstraintType(
            lambda check, c, assertion: check.hasEntropy(c.column, assertion),
            required=("column", "assertion"),
        ),
    )
    config = config_with(
        {
            "name": "custom",
            "constraints": [{"type": "has_entropy", "column": "region", "assertion": "> 0.5"}],
        }
    )

    assert run_deequ_checks(spark, orders_df, config).outcomes[0].passed


def test_no_checks_means_nothing_to_run(spark, orders_df):
    config = parse_config(
        {
            "version": 1,
            "dataset": {"name": "orders"},
            "custom_sql": [{"name": "x", "sql": "SELECT 0", "assertion": "== 0"}],
        }
    )

    assert run_deequ_checks(spark, orders_df, config).outcomes == []
