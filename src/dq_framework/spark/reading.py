"""Read configs and datasets through Spark, so any filesystem or catalog Spark supports works."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

from dq_framework.core.filters import filter_to_sql
from dq_framework.core.models import Dataset, SourceSpec
from dq_framework.errors import ConfigError, SourceError

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


CONFIG_SUFFIXES = (".yaml", ".yml", ".json")


def read_config_text(spark: SparkSession, uri: str) -> str:
    """Read a config file from a local path or any URI Spark can read (s3://, abfss://, ...)."""
    if _is_local(uri):
        try:
            return _local_path(uri).read_text(encoding="utf-8")
        except OSError as exc:
            raise ConfigError([f"cannot read config file: {exc}"], source=uri) from exc
    return _read_text_with_spark(spark, uri)


def list_config_files(spark: SparkSession, prefix: str) -> list[str]:
    """List the .yaml, .yml and .json files directly under a local folder or any URI."""
    if _is_local(prefix):
        folder = _local_path(prefix)
        if not folder.is_dir():
            raise ConfigError([f"config folder does not exist: {folder}"], source=prefix)
        files = sorted(str(path) for path in folder.iterdir() if path.is_file())
    else:
        files = _list_with_hadoop(spark, prefix)

    configs = [name for name in files if name.lower().endswith(CONFIG_SUFFIXES)]
    if not configs:
        raise ConfigError(["no .yaml, .yml or .json config files found"], source=prefix)
    return configs


def load_dataset(spark: SparkSession, dataset: Dataset, df: DataFrame | None = None) -> DataFrame:
    """Return the data to check: `df` if given, otherwise the configured source, then filtered."""
    if df is None:
        if dataset.source is None:
            raise ConfigError(["dataset.source: is required unless a DataFrame is passed with df="])
        df = _read_source(spark, dataset.name, dataset.source)

    dataset_filter = filter_to_sql(dataset.filters)
    if dataset_filter is None:
        return df
    problems = filter_problems(df, {"dataset.filters": dataset_filter})
    if problems:
        raise ConfigError(problems)
    return df.where(dataset_filter)


def filter_problems(df: DataFrame, filters: Mapping[str, str]) -> list[str]:
    """Have Spark parse and resolve each filter against `df`, without reading any data.

    `filters` maps a config location (e.g. "checks[0].constraints[1].filter") to its SQL.
    Returns one problem per filter with a typo or an unknown column.
    """
    from pyspark.errors import AnalysisException

    problems = []
    for location, sql in filters.items():
        try:
            df.where(sql)
        except AnalysisException as exc:
            problems.append(f"{location}: {short_error(exc)}")
    return problems


def describe_source(dataset: Dataset, df: DataFrame | None = None) -> str:
    """A short label for where the data came from, stored with every result row."""
    if df is not None or dataset.source is None:
        return "dataframe"
    if dataset.source.type == "table":
        return str(dataset.source.table)
    return f"{dataset.source.format}:{dataset.source.path}"


def _read_source(spark: SparkSession, name: str, source: SourceSpec) -> DataFrame:
    from pyspark.errors import AnalysisException

    try:
        if source.type == "table":
            return spark.table(str(source.table))
        return spark.read.format(str(source.format)).options(**source.options).load(source.path)
    except AnalysisException as exc:
        where = source.table if source.type == "table" else source.path
        raise SourceError(f"cannot read dataset '{name}' from {where}: {short_error(exc)}") from exc


def _read_text_with_spark(spark: SparkSession, uri: str) -> str:
    from py4j.protocol import Py4JJavaError
    from pyspark.errors import AnalysisException

    try:
        rows = spark.read.text(uri, wholetext=True).collect()
    except (AnalysisException, Py4JJavaError) as exc:
        raise ConfigError([f"cannot read config file: {short_error(exc)}"], source=uri) from exc
    if not rows:
        raise ConfigError(["config file is empty"], source=uri)
    return str(rows[0][0])


def _list_with_hadoop(spark: SparkSession, prefix: str) -> list[str]:
    from py4j.protocol import Py4JJavaError

    jvm: Any = spark._jvm
    try:
        path = jvm.org.apache.hadoop.fs.Path(prefix)
        filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
        statuses = filesystem.listStatus(path)
    except Py4JJavaError as exc:
        raise ConfigError([f"cannot list config files: {short_error(exc)}"], prefix) from exc
    return sorted(str(status.getPath().toString()) for status in statuses if status.isFile())


def _is_local(uri: str) -> bool:
    return urlparse(uri).scheme in ("", "file")


def _local_path(uri: str) -> Path:
    return Path(urlparse(uri).path) if uri.startswith("file:") else Path(uri)


def short_error(exc: Exception) -> str:
    """The first line of a Spark error; the rest is usually a long query plan."""
    return str(exc).strip().splitlines()[0]
