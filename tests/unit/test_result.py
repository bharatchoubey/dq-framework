import pytest

from dq_framework import DataQualityFailed
from dq_framework.core.result import DQResult, Metric, RuleOutcome, RuleResults


def outcome(rule_id, passed, level="error", message=None, **extra):
    return RuleOutcome(
        source="deequ",
        check_name="core",
        level=level,
        constraint=f"Constraint({rule_id})",
        passed=passed,
        message=message,
        rule_id=rule_id,
        **extra,
    )


def make_result(*outcomes, metrics=()):
    return DQResult.from_rule_results(
        dataset="orders",
        source_ref="sales_db.orders",
        results=[RuleResults(outcomes=list(outcomes), metrics=list(metrics))],
        tags={"team": "sales"},
    )


def test_run_passes_when_no_error_level_rule_fails():
    result = make_result(outcome("a", True), outcome("b", False, level="warning", message="meh"))

    assert result.passed
    assert result.failures == []
    assert [o.rule_id for o in result.warnings] == ["b"]


def test_run_fails_when_an_error_level_rule_fails():
    result = make_result(outcome("a", False, message="Value: 0.5 does not meet ..."))

    assert not result.passed
    assert [o.rule_id for o in result.failures] == ["a"]


def test_results_from_each_rule_kind_are_combined():
    result = DQResult.from_rule_results(
        dataset="orders",
        source_ref="sales_db.orders",
        results=[
            RuleResults(outcomes=[outcome("a", True)], metrics=[Metric("Dataset", "*", "Size", 7)]),
            RuleResults(outcomes=[outcome("b", True)]),
        ],
    )

    assert [o.rule_id for o in result.outcomes] == ["a", "b"]
    assert len(result.metrics) == 1
    assert result.run_ts.tzinfo is not None
    assert len(result.run_id) == 36


def test_summary_lists_errors_then_warnings():
    result = make_result(
        outcome("ok", True),
        outcome("BR-2", False, level="warning", message="Value: 1.0 does not meet ..."),
        outcome("BR-1", False, message="Value: 0.8 does not meet ..."),
    )

    assert result.summary().splitlines() == [
        "DQ FAILED for orders (sales_db.orders): 1 error(s), 1 warning(s), 1 passed",
        "  ERROR   core / BR-1: Value: 0.8 does not meet ...",
        "  WARNING core / BR-2: Value: 1.0 does not meet ...",
    ]


@pytest.mark.parametrize(
    ("outcomes", "status"),
    [
        ([outcome("a", True)], "PASSED"),
        ([outcome("a", False, level="warning")], "PASSED WITH WARNINGS"),
    ],
)
def test_summary_status(outcomes, status):
    assert make_result(*outcomes).summary().startswith(f"DQ {status} for orders")


def test_raise_if_failed_carries_the_result():
    result = make_result(outcome("BR-1", False, message="boom"))

    with pytest.raises(DataQualityFailed) as excinfo:
        result.raise_if_failed()

    assert excinfo.value.result is result
    assert "core / BR-1: boom" in str(excinfo.value)


def test_raise_if_failed_is_quiet_when_the_run_passed():
    make_result(outcome("a", True), outcome("b", False, level="warning")).raise_if_failed()


def test_check_rows_follow_the_results_table_layout():
    result = make_result(
        outcome("BR-1", False, message="boom", description="Ids are complete", filter="dt = 'x'")
    )

    (row,) = result.check_rows()

    assert row == {
        "run_id": result.run_id,
        "run_ts": result.run_ts,
        "run_date": result.run_ts.date(),
        "dataset": "orders",
        "source_ref": "sales_db.orders",
        "rule_source": "deequ",
        "check_name": "core",
        "level": "error",
        "rule_id": "BR-1",
        "rule_description": "Ids are complete",
        "constraint": "Constraint(BR-1)",
        "status": "failed",
        "message": "boom",
        "effective_filter": "dt = 'x'",
        "tags": {"team": "sales"},
    }


def test_metric_rows_follow_the_metrics_table_layout():
    result = make_result(metrics=[Metric("Column", "email", "Completeness", 0.97)])

    (row,) = result.metric_rows()

    assert row["entity"] == "Column"
    assert row["instance"] == "email"
    assert row["name"] == "Completeness"
    assert row["value"] == 0.97
    assert row["run_id"] == result.run_id
