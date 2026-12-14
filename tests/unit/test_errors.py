import pytest

from dq_framework import ConfigError, DQError


def test_config_error_lists_every_problem():
    error = ConfigError(["dataset.name is required", "checks[0].level must be one of ..."])

    message = str(error)

    assert "2 problem(s)" in message
    assert "  - dataset.name is required" in message
    assert "  - checks[0].level must be one of ..." in message


def test_config_error_mentions_the_source_when_given():
    error = ConfigError(["dataset.name is required"], source="s3://bucket/orders.yaml")

    assert "in s3://bucket/orders.yaml" in str(error)


def test_all_framework_errors_can_be_caught_as_dq_error():
    with pytest.raises(DQError):
        raise ConfigError(["boom"])
