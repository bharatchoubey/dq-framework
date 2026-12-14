"""Typed, immutable representation of a DQ config.

These classes only hold data. Parsing and validation live in `core/config.py`.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

# A filter is a SQL string, a list of filters (combined with AND),
# or {"any": [...]} / {"all": [...]}. See core/filters.py.
FilterSpec = str | list[Any] | dict[str, Any]

Level = Literal["error", "warning"]
SourceType = Literal["table", "path"]
SinkType = Literal["table", "path", "none"]
ResultFormat = Literal["parquet", "delta", "iceberg"]


@dataclass(frozen=True)
class SourceSpec:
    """Where the data to check comes from."""

    type: SourceType
    table: str | None = None
    path: str | None = None
    format: str | None = None
    options: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Dataset:
    """The data being checked. `source` may be omitted if a DataFrame is passed at runtime."""

    name: str
    source: SourceSpec | None = None
    filters: FilterSpec | None = None
    cache: bool | None = None  # None means "auto": cache when the data is read more than once


@dataclass(frozen=True)
class ResultsSpec:
    """Where check results and metrics are written."""

    sink: SinkType = "none"
    table_namespace: str | None = None
    format: ResultFormat = "parquet"
    path: str | None = None
    metrics_repository: str | None = None


@dataclass(frozen=True)
class Constraint:
    """A single Deequ rule, e.g. `is_complete` on `order_id`.

    `args` holds the type-specific settings such as `values`, `pattern` or `expression`.
    """

    type: str
    column: str | None = None
    assertion: str | None = None
    filter: FilterSpec | None = None
    rule_id: str | None = None
    description: str | None = None
    args: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Check:
    """A named group of constraints that pass or fail together at one level."""

    name: str
    level: Level = "error"
    constraints: tuple[Constraint, ...] = ()


@dataclass(frozen=True)
class CustomSqlRule:
    """A SQL query that returns one number, compared against `assertion`."""

    name: str
    sql: str
    assertion: str
    level: Level = "error"
    rule_id: str | None = None
    description: str | None = None


@dataclass(frozen=True)
class AnomalyRule:
    """Compares a metric with its history, e.g. today's row count against yesterday's.

    `params` holds the strategy settings such as `max_rate_decrease`.
    """

    metric: str
    strategy: str
    column: str | None = None
    filter: FilterSpec | None = None
    level: Level = "warning"
    rule_id: str | None = None
    description: str | None = None
    params: Mapping[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class DQConfig:
    """A complete, validated DQ config for one dataset."""

    version: int
    dataset: Dataset
    results: ResultsSpec = field(default_factory=ResultsSpec)
    checks: tuple[Check, ...] = ()
    custom_sql: tuple[CustomSqlRule, ...] = ()
    anomaly_detection: tuple[AnomalyRule, ...] = ()
    tags: Mapping[str, str] = field(default_factory=dict)
