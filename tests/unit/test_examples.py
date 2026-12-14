"""The example configs in the README and examples/ must stay valid."""

from pathlib import Path

import pytest

from dq_framework import load_config_file
from dq_framework.spark.anomaly import anomaly_problems
from dq_framework.spark.constraints import constraint_problems

EXAMPLES = sorted((Path(__file__).parents[2] / "examples" / "configs").glob("*.*"))


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.name)
def test_example_config_is_valid(path):
    config = load_config_file(path, params={"run_date": "2026-12-05"})

    assert constraint_problems(config) == []
    assert anomaly_problems(config) == []


def test_there_are_examples_to_check():
    assert {path.suffix for path in EXAMPLES} == {".yaml", ".json"}
