"""Turn filters from the config into Spark SQL predicates.

A filter can be written three ways:
  - a SQL string:              "region IN ('US', 'CA') OR is_test = false"
  - a list (combined with AND): ["dt = '2026-12-05'", "status NOT IN ('TEST')"]
  - a group:                    {"any": [...]} for OR, {"all": [...]} for AND

Groups and lists can be nested. Every part is wrapped in parentheses before it is
combined, so an OR inside one part can never change the meaning of the others.
"""

from __future__ import annotations

from typing import Any

_GROUP_OPERATORS = {"all": "AND", "any": "OR"}


def filter_to_sql(spec: Any) -> str | None:
    """Render a filter as one SQL predicate. Raises ValueError if the filter is malformed."""
    if spec is None:
        return None
    if isinstance(spec, str):
        if not spec.strip():
            raise ValueError("a filter expression must not be empty")
        return spec.strip()
    if isinstance(spec, list):
        return _join(spec, "AND", "a filter list")
    if isinstance(spec, dict):
        if len(spec) != 1 or next(iter(spec)) not in _GROUP_OPERATORS:
            raise ValueError("a filter group must have exactly one key: 'any' or 'all'")
        key, items = next(iter(spec.items()))
        if not isinstance(items, list):
            raise ValueError(f"'{key}' must be a list of filters")
        return _join(items, _GROUP_OPERATORS[key], f"'{key}'")
    raise ValueError(
        f"a filter must be a SQL string, a list, or an any/all group; got {type(spec).__name__}"
    )


def combine_filters(*filters: str | None) -> str | None:
    """AND together already-rendered predicates, ignoring any that are None."""
    parts = [part for part in filters if part]
    if not parts:
        return None
    if len(parts) == 1:
        return parts[0]
    return " AND ".join(f"({part})" for part in parts)


def _join(items: list[Any], operator: str, label: str) -> str:
    if not items:
        raise ValueError(f"{label} must not be empty")
    parts = [filter_to_sql(item) for item in items]
    if len(parts) == 1:
        return str(parts[0])
    return f" {operator} ".join(f"({part})" for part in parts)
