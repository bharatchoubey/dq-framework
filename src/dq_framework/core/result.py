"""What a DQ run produces: one outcome per rule, plus the metrics Deequ computed."""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Literal

from dq_framework.core.models import Level
from dq_framework.errors import DataQualityFailed

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

RuleSource = Literal["deequ", "custom_sql", "anomaly"]


@dataclass(frozen=True)
class RuleOutcome:
    """The result of evaluating one rule."""

    source: RuleSource
    check_name: str
    level: Level
    constraint: str
    passed: bool
    message: str | None = None
    rule_id: str | None = None
    description: str | None = None
    filter: str | None = None  # the effective filter: dataset filter AND rule filter


@dataclass(frozen=True)
class Metric:
    """A metric Deequ computed while checking, e.g. Completeness of `email` = 0.97."""

    entity: str
    instance: str
    name: str
    value: float


@dataclass(frozen=True)
class RuleResults:
    """Outcomes and metrics from one kind of rule (Deequ checks, custom SQL, ...)."""

    outcomes: list[RuleOutcome] = field(default_factory=list)
    metrics: list[Metric] = field(default_factory=list)


@dataclass(frozen=True)
class DQResult:
    """Everything one DQ run found for one dataset."""

    run_id: str
    run_ts: datetime
    dataset: str
    source_ref: str
    outcomes: tuple[RuleOutcome, ...] = ()
    metrics: tuple[Metric, ...] = ()
    tags: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def from_rule_results(
        cls,
        dataset: str,
        source_ref: str,
        results: Iterable[RuleResults],
        tags: Mapping[str, str] | None = None,
    ) -> DQResult:
        """Combine the results of each kind of rule into one result with a new run id."""
        results = list(results)
        return cls(
            run_id=str(uuid.uuid4()),
            run_ts=datetime.now(timezone.utc),
            dataset=dataset,
            source_ref=source_ref,
            outcomes=tuple(outcome for result in results for outcome in result.outcomes),
            metrics=tuple(metric for result in results for metric in result.metrics),
            tags=dict(tags or {}),
        )

    @property
    def failures(self) -> list[RuleOutcome]:
        """Rules at `error` level that failed."""
        return [o for o in self.outcomes if not o.passed and o.level == "error"]

    @property
    def warnings(self) -> list[RuleOutcome]:
        """Rules at `warning` level that failed."""
        return [o for o in self.outcomes if not o.passed and o.level == "warning"]

    @property
    def passed(self) -> bool:
        """True when no `error` level rule failed. Warnings do not fail a run."""
        return not self.failures

    def summary(self) -> str:
        """A short, human-readable report of the run, listing every failed rule."""
        if self.failures:
            status = "FAILED"
        elif self.warnings:
            status = "PASSED WITH WARNINGS"
        else:
            status = "PASSED"
        passed_count = sum(o.passed for o in self.outcomes)
        lines = [
            f"DQ {status} for {self.dataset} ({self.source_ref}): "
            f"{len(self.failures)} error(s), {len(self.warnings)} warning(s), "
            f"{passed_count} passed"
        ]
        for outcome in self.failures + self.warnings:
            label = outcome.rule_id or outcome.constraint
            lines.append(
                f"  {outcome.level.upper():<7} {outcome.check_name} / {label}: {outcome.message}"
            )
        return "\n".join(lines)

    def raise_if_failed(self) -> None:
        """Raise DataQualityFailed if any `error` level rule failed."""
        if not self.passed:
            raise DataQualityFailed(self.summary(), result=self)

    def check_rows(self) -> list[dict[str, Any]]:
        """One row per rule, in the layout of the `dq_check_results` table."""
        return [
            {
                **self._run_columns(),
                "rule_source": outcome.source,
                "check_name": outcome.check_name,
                "level": outcome.level,
                "rule_id": outcome.rule_id,
                "rule_description": outcome.description,
                "constraint": outcome.constraint,
                "status": "passed" if outcome.passed else "failed",
                "message": outcome.message,
                "effective_filter": outcome.filter,
                "tags": dict(self.tags),
            }
            for outcome in self.outcomes
        ]

    def metric_rows(self) -> list[dict[str, Any]]:
        """One row per metric, in the layout of the `dq_metrics` table."""
        return [
            {
                **self._run_columns(),
                "entity": metric.entity,
                "instance": metric.instance,
                "name": metric.name,
                "value": metric.value,
                "tags": dict(self.tags),
            }
            for metric in self.metrics
        ]

    def as_dataframes(self, spark: SparkSession | None = None) -> tuple[DataFrame, DataFrame]:
        """Return (check results, metrics) as DataFrames, using the active session by default."""
        from dq_framework.spark.sinks import to_dataframes

        return to_dataframes(self, spark)

    def _run_columns(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "run_ts": self.run_ts,
            "run_date": self.run_ts.date(),
            "dataset": self.dataset,
            "source_ref": self.source_ref,
        }
