import os

import pytest

from dq_framework import DeequSetupError
from dq_framework.spark import deequ_setup
from dq_framework.spark.deequ_setup import (
    DEEQU_COORDINATES,
    deequ_maven_coordinate,
    ensure_deequ_ready,
)


class FakeSession:
    version = "3.5.4"


def make_connect_session():
    connect_class = type("SparkSession", (), {"__module__": "pyspark.sql.connect.session"})
    return connect_class()


def test_coordinate_is_chosen_by_spark_minor_version():
    assert deequ_maven_coordinate("3.5.4") == "com.amazon.deequ:deequ:2.0.21-spark-3.5"
    assert deequ_maven_coordinate("4.1.0") == "com.amazon.deequ:deequ:2.0.18-spark-4.1"


def test_unsupported_spark_version_lists_the_supported_ones():
    with pytest.raises(DeequSetupError, match=r"Spark 3\.3\.2 is not supported.*3\.5, 4\.1"):
        deequ_maven_coordinate("3.3.2")


def test_spark_connect_sessions_are_rejected_with_advice():
    with pytest.raises(DeequSetupError, match="Spark Connect sessions are not supported"):
        ensure_deequ_ready(make_connect_session())


def test_missing_deequ_jar_names_the_coordinate_to_attach(monkeypatch):
    monkeypatch.setattr(deequ_setup, "_deequ_on_classpath", lambda spark: False)

    with pytest.raises(DeequSetupError) as excinfo:
        ensure_deequ_ready(FakeSession())

    assert "spark.jars.packages=com.amazon.deequ:deequ:2.0.21-spark-3.5" in str(excinfo.value)


def test_ready_session_sets_spark_version_for_pydeequ(monkeypatch):
    monkeypatch.setattr(deequ_setup, "_deequ_on_classpath", lambda spark: True)
    monkeypatch.delenv("SPARK_VERSION", raising=False)

    ensure_deequ_ready(FakeSession())

    assert os.environ["SPARK_VERSION"] == "3.5"


def test_coordinates_match_the_installed_pydeequ(monkeypatch):
    monkeypatch.setenv("SPARK_VERSION", "3.5")
    from pydeequ.configs import SPARK_TO_DEEQU_COORD_MAPPING

    assert DEEQU_COORDINATES == SPARK_TO_DEEQU_COORD_MAPPING
