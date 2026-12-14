import pytest

from dq_framework.core.config import parse_config
from dq_framework.spark import constraints
from dq_framework.spark.constraints import (
    CONSTRAINT_TYPES,
    ConstraintType,
    constraint_problems,
    register_constraint,
)


def config_with(*constraint_dicts):
    return parse_config(
        {
            "version": 1,
            "dataset": {"name": "orders"},
            "checks": [{"name": "core", "constraints": list(constraint_dicts)}],
        }
    )


def test_valid_constraints_have_no_problems():
    config = config_with(
        {"type": "is_complete", "column": "order_id"},
        {"type": "has_completeness", "column": "email", "assertion": ">= 0.9"},
        {"type": "has_uniqueness", "columns": ["order_id", "dt"], "assertion": "== 1"},
        {"type": "is_contained_in", "column": "status", "values": ["NEW", "SHIPPED"]},
        {"type": "satisfies", "expression": "amount >= 0"},
        {"type": "has_data_type", "column": "amount", "data_type": "Numeric"},
        {"type": "has_approx_quantile", "column": "amount", "quantile": 0.5, "assertion": "> 1"},
    )

    assert constraint_problems(config) == []


def test_unknown_type_suggests_the_closest_one():
    config = config_with({"type": "is_completed", "column": "order_id"})

    assert constraint_problems(config) == [
        "checks[0].constraints[0].type: unknown constraint type 'is_completed' "
        "(did you mean 'is_complete'?)"
    ]


def test_missing_required_settings_are_reported():
    config = config_with({"type": "is_contained_in", "column": "status"}, {"type": "has_min"})

    assert constraint_problems(config) == [
        "checks[0].constraints[0].values: is required for is_contained_in",
        "checks[0].constraints[1].column: is required for has_min",
        "checks[0].constraints[1].assertion: is required for has_min",
    ]


def test_settings_that_do_not_belong_to_the_type_are_reported():
    config = config_with({"type": "is_complete", "column": "id", "patern": "x", "assertion": "> 0"})

    assert constraint_problems(config) == [
        "checks[0].constraints[0].assertion: is not a setting of is_complete",
        "checks[0].constraints[0].patern: is not a setting of is_complete",
    ]


def test_multi_column_types_need_column_or_columns():
    config = config_with({"type": "has_uniqueness", "assertion": "== 1"})

    assert constraint_problems(config) == [
        "checks[0].constraints[0]: has_uniqueness needs one of: column, columns"
    ]


@pytest.mark.parametrize(
    ("constraint", "problem"),
    [
        (
            {"type": "is_contained_in", "column": "s", "values": []},
            "values: must be a non-empty list",
        ),
        (
            {"type": "has_pattern", "column": "s", "pattern": 5},
            "pattern: must be a string",
        ),
        (
            {"type": "has_approx_quantile", "column": "a", "quantile": 2, "assertion": "> 0"},
            "quantile: must be between 0 and 1; got 2",
        ),
        (
            {"type": "has_data_type", "column": "a", "data_type": "Decimal"},
            "data_type: must be one of: Null, Fractional, Integral, Boolean, String, Numeric",
        ),
    ],
)
def test_setting_values_are_checked(constraint, problem):
    assert constraint_problems(config_with(constraint)) == [f"checks[0].constraints[0].{problem}"]


def test_unknown_columns_are_reported_when_columns_are_given():
    config = config_with(
        {"type": "is_complete", "column": "Order_ID"},
        {"type": "is_complete", "column": "regon"},
        {"type": "has_uniqueness", "columns": ["order_id", "dtt"], "assertion": "== 1"},
    )

    problems = constraint_problems(config, columns=["order_id", "region", "dt"])

    assert problems == [
        "checks[0].constraints[1]: column 'regon' does not exist in the dataset "
        "(did you mean 'region'?)",
        "checks[0].constraints[2]: column 'dtt' does not exist in the dataset (did you mean 'dt'?)",
    ]


def test_new_constraint_types_can_be_registered(monkeypatch):
    monkeypatch.setattr(constraints, "CONSTRAINT_TYPES", dict(CONSTRAINT_TYPES))
    register_constraint(
        "is_email",
        ConstraintType(lambda check, c, a: check.containsEmail(c.column), required=("column",)),
    )

    assert constraint_problems(config_with({"type": "is_email", "column": "email"})) == []


def test_registering_an_existing_type_is_refused():
    with pytest.raises(ValueError, match="already registered"):
        register_constraint("is_complete", CONSTRAINT_TYPES["is_complete"])
