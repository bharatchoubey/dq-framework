"""The constraint types a config can use, and how each one is added to a PyDeequ Check.

To add a new type, call `register_constraint` with a `ConstraintType`.
"""

from __future__ import annotations

import difflib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from dq_framework.core.assertions import Assertion, parse_assertion
from dq_framework.core.filters import filter_to_sql
from dq_framework.core.models import Constraint, DQConfig

# Receives a pydeequ Check, the constraint and its parsed assertion (None if not set),
# and returns the Check with the constraint added.
Builder = Callable[[Any, Constraint, "Assertion | None"], Any]

DATA_TYPES = ("Null", "Fractional", "Integral", "Boolean", "String", "Numeric")


@dataclass(frozen=True)
class ConstraintType:
    """How to build one constraint type, and which settings it requires or accepts."""

    build: Builder
    required: tuple[str, ...] = ()
    optional: tuple[str, ...] = ()
    one_of: tuple[str, ...] = ()  # at least one of these settings must be present

    @property
    def allowed(self) -> set[str]:
        return {*self.required, *self.optional, *self.one_of}


def _column_metric(method: str) -> ConstraintType:
    """A constraint on one column's metric, e.g. hasMin(column, assertion)."""
    return ConstraintType(
        lambda check, c, a: getattr(check, method)(c.column, a),
        required=("column", "assertion"),
    )


def _columns(constraint: Constraint) -> list[str]:
    return list(constraint.args.get("columns") or [constraint.column])


def _has_data_type(check: Any, constraint: Constraint, assertion: Assertion | None) -> Any:
    from pydeequ.checks import ConstrainableDataTypes

    data_type = ConstrainableDataTypes[constraint.args["data_type"]]
    return check.hasDataType(constraint.column, data_type, assertion)


CONSTRAINT_TYPES: dict[str, ConstraintType] = {
    "is_complete": ConstraintType(
        lambda check, c, a: check.isComplete(c.column), required=("column",)
    ),
    "has_completeness": _column_metric("hasCompleteness"),
    "is_unique": ConstraintType(lambda check, c, a: check.isUnique(c.column), required=("column",)),
    "has_uniqueness": ConstraintType(
        lambda check, c, a: check.hasUniqueness(_columns(c), a),
        required=("assertion",),
        one_of=("column", "columns"),
    ),
    "has_distinctness": ConstraintType(
        lambda check, c, a: check.hasDistinctness(_columns(c), a),
        required=("assertion",),
        one_of=("column", "columns"),
    ),
    "has_size": ConstraintType(lambda check, c, a: check.hasSize(a), required=("assertion",)),
    "is_contained_in": ConstraintType(
        lambda check, c, a: check.isContainedIn(c.column, [str(v) for v in c.args["values"]], a),
        required=("column", "values"),
        optional=("assertion",),
    ),
    "has_pattern": ConstraintType(
        lambda check, c, a: check.hasPattern(c.column, c.args["pattern"], a),
        required=("column", "pattern"),
        optional=("assertion",),
    ),
    "satisfies": ConstraintType(
        lambda check, c, a: check.satisfies(
            c.args["expression"], c.args.get("name") or c.rule_id or c.args["expression"], a
        ),
        required=("expression",),
        optional=("name", "assertion"),
    ),
    "has_min": _column_metric("hasMin"),
    "has_max": _column_metric("hasMax"),
    "has_mean": _column_metric("hasMean"),
    "has_sum": _column_metric("hasSum"),
    "has_standard_deviation": _column_metric("hasStandardDeviation"),
    "has_approx_count_distinct": _column_metric("hasApproxCountDistinct"),
    "has_min_length": _column_metric("hasMinLength"),
    "has_max_length": _column_metric("hasMaxLength"),
    "is_non_negative": ConstraintType(
        lambda check, c, a: check.isNonNegative(c.column, a),
        required=("column",),
        optional=("assertion",),
    ),
    "is_positive": ConstraintType(
        lambda check, c, a: check.isPositive(c.column, a),
        required=("column",),
        optional=("assertion",),
    ),
    "has_data_type": ConstraintType(
        _has_data_type, required=("column", "data_type"), optional=("assertion",)
    ),
    "has_approx_quantile": ConstraintType(
        lambda check, c, a: check.hasApproxQuantile(c.column, c.args["quantile"], a),
        required=("column", "quantile", "assertion"),
    ),
}


def register_constraint(name: str, constraint_type: ConstraintType) -> None:
    """Make a new constraint type available to configs."""
    if name in CONSTRAINT_TYPES:
        raise ValueError(f"constraint type '{name}' is already registered")
    CONSTRAINT_TYPES[name] = constraint_type


def add_constraint(check: Any, constraint: Constraint) -> Any:
    """Add one configured constraint (and its rule filter, if any) to a pydeequ Check."""
    assertion = parse_assertion(constraint.assertion) if constraint.assertion else None
    check = CONSTRAINT_TYPES[constraint.type].build(check, constraint, assertion)
    rule_filter = filter_to_sql(constraint.filter)
    return check.where(rule_filter) if rule_filter else check


def constraint_problems(config: DQConfig, columns: Sequence[str] | None = None) -> list[str]:
    """Check every constraint's type and settings, and (if given) that its columns exist."""
    problems = []
    for check_index, check in enumerate(config.checks):
        for index, constraint in enumerate(check.constraints):
            path = f"checks[{check_index}].constraints[{index}]"
            problems += _settings_problems(constraint, path)
            if columns is not None:
                problems += _column_problems(constraint, path, columns)
    return problems


def _settings_problems(constraint: Constraint, path: str) -> list[str]:
    if not constraint.type:
        return []  # already reported as missing when the config was parsed
    constraint_type = CONSTRAINT_TYPES.get(constraint.type)
    if constraint_type is None:
        return [
            f"{path}.type: unknown constraint type '{constraint.type}'"
            f"{_did_you_mean(constraint.type, CONSTRAINT_TYPES)}"
        ]

    present = _present_settings(constraint)
    problems = [
        f"{path}.{name}: is required for {constraint.type}"
        for name in constraint_type.required
        if name not in present
    ]
    if constraint_type.one_of and not present & set(constraint_type.one_of):
        problems.append(
            f"{path}: {constraint.type} needs one of: {', '.join(constraint_type.one_of)}"
        )
    for name in sorted(present - constraint_type.allowed):
        hint = _did_you_mean(name, constraint_type.allowed)
        problems.append(f"{path}.{name}: is not a setting of {constraint.type}{hint}")
    return problems + _value_problems(constraint, path)


def _present_settings(constraint: Constraint) -> set[str]:
    present = set(constraint.args)
    if constraint.column:
        present.add("column")
    if constraint.assertion:
        present.add("assertion")
    return present


def _value_problems(constraint: Constraint, path: str) -> list[str]:
    args = constraint.args
    problems = []
    for name in ("values", "columns"):
        if name in args and (not isinstance(args[name], list) or not args[name]):
            problems.append(f"{path}.{name}: must be a non-empty list")
    for name in ("pattern", "expression", "name"):
        if name in args and not isinstance(args[name], str):
            problems.append(f"{path}.{name}: must be a string")
    if "quantile" in args:
        quantile = args["quantile"]
        if isinstance(quantile, bool) or not isinstance(quantile, (int, float)):
            problems.append(f"{path}.quantile: must be a number between 0 and 1")
        elif not 0 <= quantile <= 1:
            problems.append(f"{path}.quantile: must be between 0 and 1; got {quantile}")
    if "data_type" in args and args["data_type"] not in DATA_TYPES:
        problems.append(f"{path}.data_type: must be one of: {', '.join(DATA_TYPES)}")
    return problems


def _column_problems(constraint: Constraint, path: str, columns: Sequence[str]) -> list[str]:
    available = {column.lower() for column in columns}
    referenced = [constraint.column] if constraint.column else []
    if isinstance(constraint.args.get("columns"), list):
        referenced += [str(name) for name in constraint.args["columns"]]
    return [
        f"{path}: column '{name}' does not exist in the dataset{_did_you_mean(name, columns)}"
        for name in referenced
        if name.split(".")[0].strip("`").lower() not in available
    ]


def _did_you_mean(name: str, options: Any) -> str:
    close = difflib.get_close_matches(name, sorted(options), n=1)
    return f" (did you mean '{close[0]}'?)" if close else ""
