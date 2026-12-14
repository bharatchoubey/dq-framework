import subprocess
import sys

import pytest

from dq_framework.core.config import parse_config
from dq_framework.runner import DataQualityRunner, should_cache

CHECK = {"name": "core", "constraints": [{"type": "is_complete", "column": "id"}]}
SQL = {"name": "rows", "sql": "SELECT COUNT(*) FROM {table}", "assertion": "> 0"}


def config_with(cache=None, **rules):
    dataset = {"name": "orders"}
    if cache is not None:
        dataset["cache"] = cache
    return parse_config({"version": 1, "dataset": dataset, **rules})


@pytest.mark.parametrize(
    ("rules", "expected"),
    [
        ({"checks": [CHECK]}, False),
        ({"custom_sql": [SQL]}, False),
        ({"checks": [CHECK], "custom_sql": [SQL]}, True),
        ({"custom_sql": [SQL, {**SQL, "name": "rows2"}]}, True),
    ],
)
def test_auto_cache_only_when_data_is_read_more_than_once(rules, expected):
    assert should_cache(config_with(**rules)) is expected


def test_explicit_cache_setting_wins():
    assert should_cache(config_with(cache=True, checks=[CHECK])) is True
    assert should_cache(config_with(cache=False, checks=[CHECK], custom_sql=[SQL])) is False


def test_dict_and_parsed_configs_are_accepted_as_they_are():
    runner = DataQualityRunner(spark=None)
    parsed = config_with(checks=[CHECK])

    assert runner._load_config(parsed, None) == (parsed, None)
    assert (
        runner._load_config({"version": 1, "dataset": {"name": "orders"}, "checks": [CHECK]}, None)[
            0
        ]
        == parsed
    )


def test_importing_the_package_does_not_import_spark():
    code = "import sys, dq_framework; print('pyspark' in sys.modules, 'pydeequ' in sys.modules)"

    output = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    )

    assert output.stdout.strip() == "False False"
