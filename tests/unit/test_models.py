import dataclasses

import pytest

from dq_framework.core.models import Check, Constraint, Dataset, DQConfig


def test_config_defaults_to_no_sink_and_no_rules():
    config = DQConfig(version=1, dataset=Dataset(name="orders"))

    assert config.results.sink == "none"
    assert config.checks == ()
    assert config.custom_sql == ()
    assert config.anomaly_detection == ()


def test_check_level_defaults_to_error():
    check = Check(name="core", constraints=(Constraint(type="is_complete", column="id"),))

    assert check.level == "error"


def test_models_are_immutable():
    dataset = Dataset(name="orders")

    with pytest.raises(dataclasses.FrozenInstanceError):
        dataset.name = "other"  # type: ignore[misc]
