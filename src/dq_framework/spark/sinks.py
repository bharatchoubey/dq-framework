"""Turn a DQResult into DataFrames and write it to a table, a path, or a custom sink.

Two datasets are written, both partitioned by `run_date`:
  - dq_check_results: one row per rule
  - dq_metrics:       one row per metric Deequ computed
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from dq_framework.core.models import ResultsSpec
from dq_framework.core.result import DQResult
from dq_framework.errors import SinkError
from dq_framework.spark.reading import short_error

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructField, StructType

CHECK_RESULTS = "dq_check_results"
METRICS = "dq_metrics"


class ResultSink(Protocol):
    """Anything with a `write(result)` method can receive DQ results."""

    def write(self, result: DQResult) -> None: ...


class NoopSink:
    """Writes nothing. Used for `sink: none`; read results from the returned DQResult instead."""

    def write(self, result: DQResult) -> None:
        return None


class TableSink:
    """Appends results to `<namespace>.dq_check_results` and `<namespace>.dq_metrics`."""

    def __init__(
        self, spark: SparkSession, namespace: str, format: str = "parquet", path: str | None = None
    ) -> None:
        self.spark = spark
        self.namespace = namespace
        self.format = format
        self.path = path

    def write(self, result: DQResult) -> None:
        for name, df in _named_frames(self.spark, result):
            table = f"{self.namespace}.{name}"
            location = f"{self.path.rstrip('/')}/{name}" if self.path else None
            try:
                if self.format == "iceberg":
                    self._append_iceberg(df, table, location)
                else:
                    writer = df.write.format(self.format).mode("append").partitionBy("run_date")
                    if location:
                        writer = writer.option("path", location)
                    writer.saveAsTable(table)
            except Exception as exc:
                raise SinkError(f"cannot write DQ results to {table}: {short_error(exc)}") from exc

    def _append_iceberg(self, df: DataFrame, table: str, location: str | None) -> None:
        from pyspark.sql.functions import col

        if self.spark.catalog.tableExists(table):
            df.writeTo(table).append()
            return
        writer = df.writeTo(table).using("iceberg").partitionedBy(col("run_date"))
        if location:
            writer = writer.tableProperty("location", location)
        writer.create()


class PathSink:
    """Appends results under `<path>/dq_check_results` and `<path>/dq_metrics`."""

    def __init__(self, spark: SparkSession, path: str, format: str = "parquet") -> None:
        self.spark = spark
        self.path = path.rstrip("/")
        self.format = format

    def write(self, result: DQResult) -> None:
        for name, df in _named_frames(self.spark, result):
            target = f"{self.path}/{name}"
            try:
                df.write.format(self.format).mode("append").partitionBy("run_date").save(target)
            except Exception as exc:
                raise SinkError(f"cannot write DQ results to {target}: {short_error(exc)}") from exc


def build_sink(spark: SparkSession, spec: ResultsSpec) -> ResultSink:
    """Create the sink described by the config's `results` section."""
    if spec.sink == "table":
        return TableSink(spark, str(spec.table_namespace), spec.format, spec.path)
    if spec.sink == "path":
        return PathSink(spark, str(spec.path), spec.format)
    return NoopSink()


def to_dataframes(
    result: DQResult, spark: SparkSession | None = None
) -> tuple[DataFrame, DataFrame]:
    """Return (check results, metrics) as DataFrames with a fixed schema."""
    from pyspark.sql import SparkSession

    spark = spark or SparkSession.getActiveSession()
    if spark is None:
        raise SinkError("no active Spark session; pass one with as_dataframes(spark)")
    return (
        _frame(spark, result.check_rows(), _check_results_schema()),
        _frame(spark, result.metric_rows(), _metrics_schema()),
    )


def _named_frames(spark: SparkSession, result: DQResult) -> list[tuple[str, DataFrame]]:
    checks_df, metrics_df = to_dataframes(result, spark)
    frames = [(CHECK_RESULTS, checks_df)]
    if result.metrics:
        frames.append((METRICS, metrics_df))
    return frames


def _frame(spark: SparkSession, rows: list[dict], schema: StructType) -> DataFrame:
    ordered = [tuple(row[field.name] for field in schema.fields) for row in rows]
    return spark.createDataFrame(ordered, schema)


def _run_fields() -> list[StructField]:
    from pyspark.sql.types import DateType, StringType, StructField, TimestampType

    return [
        StructField("run_id", StringType(), False),
        StructField("run_ts", TimestampType(), False),
        StructField("run_date", DateType(), False),
        StructField("dataset", StringType(), False),
        StructField("source_ref", StringType(), False),
    ]


def _tags_field() -> StructField:
    from pyspark.sql.types import MapType, StringType, StructField

    return StructField("tags", MapType(StringType(), StringType()), True)


def _check_results_schema() -> StructType:
    from pyspark.sql.types import StringType, StructField, StructType

    text = StringType()
    return StructType(
        [
            *_run_fields(),
            StructField("rule_source", text, False),
            StructField("check_name", text, False),
            StructField("level", text, False),
            StructField("rule_id", text, True),
            StructField("rule_description", text, True),
            StructField("constraint", text, False),
            StructField("status", text, False),
            StructField("message", text, True),
            StructField("effective_filter", text, True),
            _tags_field(),
        ]
    )


def _metrics_schema() -> StructType:
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    text = StringType()
    return StructType(
        [
            *_run_fields(),
            StructField("entity", text, False),
            StructField("instance", text, False),
            StructField("name", text, False),
            StructField("value", DoubleType(), False),
            _tags_field(),
        ]
    )
