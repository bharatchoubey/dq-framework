"""DataQualityRunner: the single entry point for running DQ configs in a Spark job."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from dq_framework.core.config import parse_config, parse_config_text
from dq_framework.core.models import DQConfig
from dq_framework.core.result import DQResult
from dq_framework.errors import ConfigError
from dq_framework.spark.checks import check_problems, run_deequ_checks
from dq_framework.spark.custom_sql import custom_sql_problems, run_custom_sql
from dq_framework.spark.deequ_setup import ensure_deequ_ready
from dq_framework.spark.reading import (
    describe_source,
    list_config_files,
    load_dataset,
    read_config_text,
)
from dq_framework.spark.sinks import ResultSink, build_sink

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger("dq_framework")

# A config can be a local path or URI (YAML or JSON), an already-parsed dict, or a DQConfig.
ConfigSource = str | Path | Mapping[str, Any] | DQConfig


class DataQualityRunner:
    """Runs DQ configs against Spark data and writes the results.

    Pass `sink` to send results somewhere other than the sink named in each config.
    """

    def __init__(self, spark: SparkSession, sink: ResultSink | None = None) -> None:
        self.spark = spark
        self.sink = sink

    def run(
        self,
        config: ConfigSource,
        params: Mapping[str, Any] | None = None,
        df: DataFrame | None = None,
    ) -> DQResult:
        """Check one dataset. `df`, if given, is checked instead of the config's source."""
        dq_config, source = self._load_config(config, params)
        logger.info("Running DQ rules for dataset '%s'", dq_config.dataset.name)
        try:
            result = self._check(dq_config, df)
        except ConfigError as exc:
            raise ConfigError(exc.problems, exc.source or source) from None

        sink = self.sink or build_sink(self.spark, dq_config.results)
        sink.write(result)
        log = logger.info if result.passed else logger.warning
        log("%s", result.summary())
        return result

    def run_many(
        self, configs: Iterable[ConfigSource], params: Mapping[str, Any] | None = None
    ) -> list[DQResult]:
        """Check several datasets one after another. Stops at the first config that errors."""
        return [self.run(config, params) for config in configs]

    def run_prefix(self, prefix: str, params: Mapping[str, Any] | None = None) -> list[DQResult]:
        """Run every .yaml, .yml and .json config directly under a folder or URI prefix."""
        return self.run_many(list_config_files(self.spark, prefix), params)

    def _load_config(
        self, config: ConfigSource, params: Mapping[str, Any] | None
    ) -> tuple[DQConfig, str | None]:
        if isinstance(config, DQConfig):
            return config, None
        if isinstance(config, Mapping):
            return parse_config(config, params), None
        uri = str(config)
        return parse_config_text(read_config_text(self.spark, uri), params, source=uri), uri

    def _check(self, config: DQConfig, df: DataFrame | None) -> DQResult:
        if config.checks or config.anomaly_detection:
            ensure_deequ_ready(self.spark)

        data = load_dataset(self.spark, config.dataset, df)
        problems = check_problems(data, config) + custom_sql_problems(self.spark, data, config)
        if problems:
            raise ConfigError(problems)

        cache = should_cache(config)
        if cache:
            data = data.cache()
        try:
            results = [
                run_deequ_checks(self.spark, data, config),
                run_custom_sql(self.spark, data, config),
            ]
        finally:
            if cache:
                data.unpersist()

        return DQResult.from_rule_results(
            dataset=config.dataset.name,
            source_ref=describe_source(config.dataset, df),
            results=results,
            tags=config.tags,
        )


def should_cache(config: DQConfig) -> bool:
    """Cache when the data will be read more than once, unless the config says otherwise.

    Deequ checks and anomaly rules share one pass; each custom SQL rule is another pass.
    """
    if config.dataset.cache is not None:
        return config.dataset.cache
    deequ_passes = 1 if config.checks or config.anomaly_detection else 0
    return deequ_passes + len(config.custom_sql) > 1
