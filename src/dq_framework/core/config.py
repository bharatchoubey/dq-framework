"""Turn a YAML or JSON config (text, local file or dict) into a validated `DQConfig`.

Validation collects every problem it finds and raises a single `ConfigError`,
so a config author can fix everything in one pass.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from pathlib import Path
from typing import Any, get_args

import yaml

from dq_framework.core.fields import ConfigFields
from dq_framework.core.models import (
    AnomalyRule,
    Check,
    Constraint,
    CustomSqlRule,
    Dataset,
    DQConfig,
    Level,
    ResultFormat,
    ResultsSpec,
    SinkType,
    SourceSpec,
    SourceType,
)
from dq_framework.core.params import substitute_params
from dq_framework.errors import ConfigError

SUPPORTED_VERSIONS = (1,)

LEVELS = get_args(Level)
SOURCE_TYPES = get_args(SourceType)
SINK_TYPES = get_args(SinkType)
RESULT_FORMATS = get_args(ResultFormat)

_TOP_LEVEL_KEYS = {
    "version",
    "dataset",
    "results",
    "tags",
    "checks",
    "custom_sql",
    "anomaly_detection",
}
_DATASET_KEYS = {"name", "source", "filters", "cache"}
_SOURCE_KEYS = {"type", "table", "path", "format", "options"}
_RESULTS_KEYS = {"sink", "table_namespace", "format", "path", "metrics_repository"}
_CHECK_KEYS = {"name", "level", "constraints"}
_CONSTRAINT_KEYS = {"type", "column", "assertion", "filter", "rule_id", "description"}
_CUSTOM_SQL_KEYS = {"name", "sql", "assertion", "level", "rule_id", "description"}
_ANOMALY_KEYS = {"metric", "strategy", "column", "filter", "level", "rule_id", "description"}


def load_config_file(path: str | Path, params: Mapping[str, Any] | None = None) -> DQConfig:
    """Read and validate a YAML or JSON config from the local filesystem."""
    path = Path(path)
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError([f"cannot read config file: {exc}"], source=str(path)) from exc
    return parse_config_text(text, params, source=str(path))


def parse_config_text(
    text: str, params: Mapping[str, Any] | None = None, source: str | None = None
) -> DQConfig:
    """Validate a config given as YAML or JSON text (JSON is valid YAML)."""
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError([f"not valid YAML or JSON: {exc}"], source) from exc
    return parse_config(raw, params, source)


def parse_config(
    raw: Any, params: Mapping[str, Any] | None = None, source: str | None = None
) -> DQConfig:
    """Validate a config given as an already-parsed dict."""
    if not isinstance(raw, Mapping):
        raise ConfigError(["the config must be a mapping (a YAML or JSON object)"], source)

    problems: list[str] = []
    raw = substitute_params(raw, params or {}, problems)
    config = _build_config(ConfigFields(raw, "", problems))
    if problems:
        raise ConfigError(problems, source)
    return config


def _build_config(fields: ConfigFields) -> DQConfig:
    fields.reject_unknown(_TOP_LEVEL_KEYS)
    version = fields.raw.get("version")
    if version not in SUPPORTED_VERSIONS:
        fields.problem("version", f"must be one of {SUPPORTED_VERSIONS}; got {version!r}")

    dataset = _build_dataset(fields.section("dataset", required=True))
    checks = tuple(_build_check(item) for item in fields.sections("checks"))
    custom_sql = tuple(_build_custom_sql(item) for item in fields.sections("custom_sql"))
    anomalies = tuple(_build_anomaly(item) for item in fields.sections("anomaly_detection"))
    results = _build_results(fields, has_anomaly_rules=bool(anomalies))

    config = DQConfig(
        version=version if isinstance(version, int) else 0,
        dataset=dataset,
        results=results,
        checks=checks,
        custom_sql=custom_sql,
        anomaly_detection=anomalies,
        tags=fields.string_map("tags"),
    )
    _check_rules_across_sections(config, fields.problems)
    return config


def _build_dataset(fields: ConfigFields | None) -> Dataset:
    if fields is None:
        return Dataset(name="")
    fields.reject_unknown(_DATASET_KEYS)
    return Dataset(
        name=fields.required_str("name"),
        source=_build_source(fields.section("source")),
        filters=fields.filter("filters"),
        cache=_cache_setting(fields),
    )


def _cache_setting(fields: ConfigFields) -> bool | None:
    value = fields.raw.get("cache", "auto")
    if value == "auto":
        return None
    if isinstance(value, bool):
        return value
    fields.problem("cache", f"must be auto, true or false; got {value!r}")
    return None


def _build_source(fields: ConfigFields | None) -> SourceSpec | None:
    if fields is None:
        return None
    fields.reject_unknown(_SOURCE_KEYS)
    source_type = fields.choice("type", SOURCE_TYPES)
    table = fields.optional_str("table")
    path = fields.optional_str("path")
    data_format = fields.optional_str("format")

    if source_type == "table" and not table:
        fields.problem("table", "is required when type is 'table' (e.g. sales_db.orders)")
    if source_type == "path":
        if not path:
            fields.problem("path", "is required when type is 'path'")
        if not data_format:
            fields.problem("format", "is required when type is 'path' (e.g. parquet, delta)")

    return SourceSpec(
        type=source_type,
        table=table,
        path=path,
        format=data_format,
        options=fields.string_map("options"),
    )


def _build_results(top: ConfigFields, *, has_anomaly_rules: bool) -> ResultsSpec:
    fields = top.section("results")
    if fields is None:
        if has_anomaly_rules:
            top.problem("results.metrics_repository", "is required when anomaly_detection is used")
        return ResultsSpec()

    fields.reject_unknown(_RESULTS_KEYS)
    sink = fields.choice("sink", SINK_TYPES, default="none")
    table_namespace = fields.optional_str("table_namespace")
    path = fields.optional_str("path")
    metrics_repository = fields.optional_str("metrics_repository")

    if sink == "table" and not table_namespace:
        fields.problem("table_namespace", "is required when sink is 'table' (e.g. dq_results)")
    if sink == "path" and not path:
        fields.problem("path", "is required when sink is 'path'")
    if has_anomaly_rules and not metrics_repository:
        fields.problem("metrics_repository", "is required when anomaly_detection is used")
    result_format = fields.choice("format", RESULT_FORMATS, default="parquet")
    if sink == "path" and result_format == "iceberg":
        fields.problem("format", "iceberg needs a catalog table; use sink: table")

    return ResultsSpec(
        sink=sink,
        table_namespace=table_namespace,
        format=result_format,
        path=path,
        metrics_repository=metrics_repository,
    )


def _build_check(fields: ConfigFields) -> Check:
    fields.reject_unknown(_CHECK_KEYS)
    name = fields.required_str("name")
    level = fields.choice("level", LEVELS, default="error")
    constraints = tuple(_build_constraint(item) for item in fields.sections("constraints"))
    if not constraints:
        fields.problem("constraints", "must contain at least one constraint")
    return Check(name=name, level=level, constraints=constraints)


def _build_constraint(fields: ConfigFields) -> Constraint:
    return Constraint(
        type=fields.required_str("type"),
        column=fields.optional_str("column"),
        assertion=fields.assertion("assertion"),
        filter=fields.filter("filter"),
        rule_id=fields.optional_str("rule_id"),
        description=fields.optional_str("description"),
        args=fields.unknown_keys(_CONSTRAINT_KEYS),
    )


def _build_custom_sql(fields: ConfigFields) -> CustomSqlRule:
    fields.reject_unknown(_CUSTOM_SQL_KEYS)
    return CustomSqlRule(
        name=fields.required_str("name"),
        sql=fields.required_str("sql"),
        assertion=fields.assertion("assertion", required=True) or "",
        level=fields.choice("level", LEVELS, default="error"),
        rule_id=fields.optional_str("rule_id"),
        description=fields.optional_str("description"),
    )


def _build_anomaly(fields: ConfigFields) -> AnomalyRule:
    params: dict[str, float] = {}
    for key, value in fields.unknown_keys(_ANOMALY_KEYS).items():
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            params[str(key)] = float(value)
        else:
            fields.problem(str(key), f"must be a number; got {value!r}")

    return AnomalyRule(
        metric=fields.required_str("metric"),
        strategy=fields.required_str("strategy"),
        column=fields.optional_str("column"),
        filter=fields.filter("filter"),
        level=fields.choice("level", LEVELS, default="warning"),
        rule_id=fields.optional_str("rule_id"),
        description=fields.optional_str("description"),
        params=params,
    )


def _check_rules_across_sections(config: DQConfig, problems: list[str]) -> None:
    if not (config.checks or config.custom_sql or config.anomaly_detection):
        problems.append("define at least one rule under checks, custom_sql or anomaly_detection")

    _report_duplicates("check name", [check.name for check in config.checks], problems)
    _report_duplicates("custom_sql name", [rule.name for rule in config.custom_sql], problems)

    rule_ids = [constraint.rule_id for check in config.checks for constraint in check.constraints]
    rule_ids += [rule.rule_id for rule in config.custom_sql]
    rule_ids += [rule.rule_id for rule in config.anomaly_detection]
    _report_duplicates("rule_id", [rule_id for rule_id in rule_ids if rule_id], problems)


def _report_duplicates(label: str, values: list[str], problems: list[str]) -> None:
    for value, count in Counter(values).items():
        if count > 1:
            problems.append(f"{label} '{value}' is used {count} times; each must be unique")
