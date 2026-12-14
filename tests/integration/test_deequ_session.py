import os

import pytest

from dq_framework.spark.deequ_setup import ensure_deequ_ready

pytestmark = pytest.mark.integration


def test_local_session_with_deequ_jar_is_ready(spark):
    ensure_deequ_ready(spark)

    assert spark.version.startswith(os.environ["SPARK_VERSION"])


def test_pydeequ_can_be_imported_after_setup(spark):
    ensure_deequ_ready(spark)

    from pydeequ.checks import Check, CheckLevel

    assert Check(spark, CheckLevel.Error, "smoke test") is not None
