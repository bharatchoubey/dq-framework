"""Config-driven data quality checks for Spark, powered by AWS Deequ.

from dq_framework import DataQualityRunner

result = DataQualityRunner(spark).run("s3://bucket/dq/orders.yaml", params={"run_date": "..."})
result.raise_if_failed()
"""

from importlib.metadata import PackageNotFoundError, version

from dq_framework.core.config import load_config_file
from dq_framework.core.result import DQResult, Metric, RuleOutcome
from dq_framework.errors import (
    ConfigError,
    DataQualityFailed,
    DeequSetupError,
    DQError,
    SinkError,
    SourceError,
)
from dq_framework.runner import DataQualityRunner
from dq_framework.spark.deequ_setup import deequ_maven_coordinate
from dq_framework.spark.sinks import ResultSink

try:
    __version__ = version("dq-framework")
except PackageNotFoundError:
    __version__ = "0.0.0"

__all__ = [
    "ConfigError",
    "DQError",
    "DQResult",
    "DataQualityFailed",
    "DataQualityRunner",
    "DeequSetupError",
    "Metric",
    "ResultSink",
    "RuleOutcome",
    "SinkError",
    "SourceError",
    "__version__",
    "deequ_maven_coordinate",
    "load_config_file",
]
