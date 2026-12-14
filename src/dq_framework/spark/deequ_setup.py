"""Check that a Spark session can run Deequ, and prepare PyDeequ to be imported."""

from __future__ import annotations

import os
import re
from typing import TYPE_CHECKING

from dq_framework.errors import DeequSetupError

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

# Must match the mapping inside the pinned pydeequ version; a unit test keeps them in sync.
DEEQU_COORDINATES = {
    "3.5": "com.amazon.deequ:deequ:2.0.21-spark-3.5",
    "4.1": "com.amazon.deequ:deequ:2.0.18-spark-4.1",
}


def deequ_maven_coordinate(spark_version: str) -> str:
    """Return the Deequ JAR's Maven coordinate for a Spark version such as "3.5.4"."""
    try:
        return DEEQU_COORDINATES[_minor_version(spark_version)]
    except KeyError:
        supported = ", ".join(DEEQU_COORDINATES)
        raise DeequSetupError(
            f"Spark {spark_version} is not supported by Deequ. "
            f"Supported Spark versions: {supported}."
        ) from None


def ensure_deequ_ready(spark: SparkSession) -> None:
    """Fail fast, with a fix in the message, if this session cannot run Deequ checks."""
    if _is_spark_connect(spark):
        raise DeequSetupError(
            "Deequ needs a classic Spark session with JVM access; Spark Connect sessions are not "
            "supported. On Databricks, use a dedicated (single user) cluster instead of "
            "serverless or shared access mode."
        )

    coordinate = deequ_maven_coordinate(spark.version)
    if not _deequ_on_classpath(spark):
        raise DeequSetupError(
            f"The Deequ JAR is not on the Spark classpath. Attach {coordinate}, for example with "
            f"spark.jars.packages={coordinate}, spark-submit --packages {coordinate}, "
            "or --extra-jars on AWS Glue."
        )

    # pydeequ reads SPARK_VERSION once, when it is first imported.
    os.environ["SPARK_VERSION"] = _minor_version(spark.version)


def shutdown_callback_server(spark: SparkSession) -> None:
    """Stop the Py4J callback server that PyDeequ starts to call Python assertions.

    Left running, it can keep the driver process alive after the job has finished.
    PyDeequ restarts it automatically the next time it is needed.
    """
    gateway = spark.sparkContext._gateway
    if gateway is not None:
        gateway.shutdown_callback_server()


def _minor_version(spark_version: str) -> str:
    match = re.match(r"(\d+)\.(\d+)", spark_version)
    return f"{match.group(1)}.{match.group(2)}" if match else spark_version


def _is_spark_connect(spark: SparkSession) -> bool:
    return type(spark).__module__.startswith("pyspark.sql.connect")


def _deequ_on_classpath(spark: SparkSession) -> bool:
    from py4j.java_gateway import JavaClass

    jvm = spark._jvm
    return jvm is not None and isinstance(jvm.com.amazon.deequ.VerificationSuite, JavaClass)
