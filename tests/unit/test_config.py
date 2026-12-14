import json
import textwrap

import pytest

from dq_framework import ConfigError
from dq_framework.core.config import load_config_file, parse_config, parse_config_text

VALID_YAML = textwrap.dedent(
    """
    version: 1
    dataset:
      name: orders
      source: {type: table, table: sales_db.orders}
      filters:
        - "dt = '${run_date}'"
        - any: ["region IN ('US', 'CA')", "region = 'EU'"]
    results:
      sink: table
      table_namespace: dq_results
      metrics_repository: s3://bucket/dq/metrics/
    tags: {team: sales, tier: 1}
    checks:
      - name: orders_core
        constraints:
          - {rule_id: BR-001, type: is_complete, column: order_id}
          - {rule_id: BR-002, type: is_contained_in, column: status, values: [NEW, SHIPPED]}
    custom_sql:
      - rule_id: BR-010
        name: no_future_orders
        sql: "SELECT COUNT(*) FROM {table}"
        assertion: "== 0"
    anomaly_detection:
      - {metric: size, strategy: relative_rate_of_change, max_rate_decrease: 0.8}
    """
)


def minimal_config(**overrides):
    config = {
        "version": 1,
        "dataset": {"name": "orders", "source": {"type": "table", "table": "sales_db.orders"}},
        "checks": [{"name": "core", "constraints": [{"type": "is_complete", "column": "id"}]}],
    }
    config.update(overrides)
    return config


def problems_of(raw, **kwargs):
    with pytest.raises(ConfigError) as excinfo:
        parse_config(raw, **kwargs)
    return excinfo.value.problems


def test_valid_yaml_becomes_a_typed_config():
    config = parse_config_text(VALID_YAML, params={"run_date": "2026-12-05"})

    assert config.dataset.name == "orders"
    assert config.dataset.source.table == "sales_db.orders"
    assert config.dataset.filters[0] == "dt = '2026-12-05'"
    assert config.dataset.cache is None
    assert config.results.sink == "table"
    assert config.results.format == "parquet"
    assert config.tags == {"team": "sales", "tier": "1"}
    assert config.checks[0].level == "error"
    assert config.custom_sql[0].assertion == "== 0"
    assert config.anomaly_detection[0].level == "warning"
    assert config.anomaly_detection[0].params == {"max_rate_decrease": 0.8}


def test_json_text_is_accepted():
    config = parse_config_text(json.dumps(minimal_config()))

    assert config.checks[0].constraints[0].column == "id"


def test_type_specific_constraint_settings_go_into_args():
    config = parse_config_text(VALID_YAML, params={"run_date": "2026-12-05"})

    contained_in = config.checks[0].constraints[1]
    assert contained_in.args == {"values": ["NEW", "SHIPPED"]}


def test_missing_parameter_is_reported_once_with_its_location():
    raw = minimal_config()
    raw["dataset"]["filters"] = ["dt = '${run_date}'", "dt <= '${run_date}'"]

    problems = problems_of(raw)

    assert problems == [
        "dataset.filters[0]: no value for parameter ${run_date}; "
        "pass it with params={'run_date': ...}"
    ]


def test_every_problem_is_reported_together():
    raw = {
        "version": 2,
        "dataset": {"source": {"type": "path"}},
        "checks": [{"name": "core", "level": "fatal", "constraints": []}],
    }

    problems = problems_of(raw)

    assert problems == [
        "version: must be one of (1,); got 2",
        "dataset.name: is required",
        "dataset.source.path: is required when type is 'path'",
        "dataset.source.format: is required when type is 'path' (e.g. parquet, delta)",
        "checks[0].level: must be one of: error, warning; got 'fatal'",
        "checks[0].constraints: must contain at least one constraint",
    ]


def test_unknown_setting_suggests_the_closest_name():
    raw = minimal_config()
    raw["dataset"]["filter"] = "dt = '2026-12-05'"

    assert problems_of(raw) == [
        "dataset.filter: is not a recognised setting (did you mean 'filters'?)"
    ]


def test_malformed_filters_are_reported_with_their_location():
    raw = minimal_config()
    raw["dataset"]["filters"] = {"or": ["a = 1"]}
    raw["checks"][0]["constraints"][0]["filter"] = []

    assert problems_of(raw) == [
        "dataset.filters: a filter group must have exactly one key: 'any' or 'all'",
        "checks[0].constraints[0].filter: a filter list must not be empty",
    ]


def test_unparseable_assertions_are_reported_with_their_location():
    raw = minimal_config(
        custom_sql=[{"name": "no_dupes", "sql": "SELECT 1", "assertion": "zero please"}]
    )
    raw["checks"][0]["constraints"][0]["assertion"] = "=> 0.9"

    problems = problems_of(raw)

    assert len(problems) == 2
    assert problems[0].startswith("checks[0].constraints[0].assertion: cannot understand")
    assert problems[1].startswith("custom_sql[0].assertion: cannot understand")


def test_custom_sql_assertion_is_required():
    raw = minimal_config(custom_sql=[{"name": "no_dupes", "sql": "SELECT 1"}])

    assert problems_of(raw) == ["custom_sql[0].assertion: is required"]


def test_table_sink_needs_a_namespace():
    problems = problems_of(minimal_config(results={"sink": "table"}))

    assert problems == [
        "results.table_namespace: is required when sink is 'table' (e.g. dq_results)"
    ]


def test_iceberg_results_need_a_table_sink():
    problems = problems_of(
        minimal_config(results={"sink": "path", "path": "/x", "format": "iceberg"})
    )

    assert problems == ["results.format: iceberg needs a catalog table; use sink: table"]


def test_anomaly_rules_need_a_metrics_repository():
    raw = minimal_config(anomaly_detection=[{"metric": "size", "strategy": "absolute_change"}])

    assert problems_of(raw) == [
        "results.metrics_repository: is required when anomaly_detection is used"
    ]


def test_anomaly_strategy_settings_must_be_numbers():
    raw = minimal_config(
        results={"metrics_repository": "/tmp/metrics"},
        anomaly_detection=[
            {"metric": "size", "strategy": "absolute_change", "max_rate_decrease": "lots"}
        ],
    )

    assert problems_of(raw) == [
        "anomaly_detection[0].max_rate_decrease: must be a number; got 'lots'"
    ]


def test_rule_ids_must_be_unique_across_sections():
    raw = minimal_config(
        custom_sql=[{"rule_id": "BR-1", "name": "a", "sql": "SELECT 1", "assertion": "== 1"}]
    )
    raw["checks"][0]["constraints"][0]["rule_id"] = "BR-1"

    assert problems_of(raw) == ["rule_id 'BR-1' is used 2 times; each must be unique"]


def test_empty_required_value_is_reported():
    raw = minimal_config()
    raw["dataset"]["name"] = None

    assert problems_of(raw) == ["dataset.name: is required"]


def test_a_config_needs_at_least_one_rule():
    raw = minimal_config()
    del raw["checks"]

    assert problems_of(raw) == [
        "define at least one rule under checks, custom_sql or anomaly_detection"
    ]


@pytest.mark.parametrize(("value", "expected"), [("auto", None), (True, True), (False, False)])
def test_cache_setting(value, expected):
    raw = minimal_config()
    raw["dataset"]["cache"] = value

    assert parse_config(raw).dataset.cache is expected


def test_invalid_cache_setting_is_rejected():
    raw = minimal_config()
    raw["dataset"]["cache"] = "sometimes"

    assert problems_of(raw) == ["dataset.cache: must be auto, true or false; got 'sometimes'"]


def test_non_string_values_ask_to_be_quoted():
    raw = minimal_config()
    raw["checks"][0]["constraints"][0]["rule_id"] = 101

    assert problems_of(raw) == [
        "checks[0].constraints[0].rule_id: must be a string, got int (try quoting it)"
    ]


def test_broken_yaml_raises_config_error():
    with pytest.raises(ConfigError, match="not valid YAML or JSON"):
        parse_config_text("dataset: [unclosed")


def test_top_level_must_be_a_mapping():
    with pytest.raises(ConfigError, match="must be a mapping"):
        parse_config_text("- just\n- a list\n")


def test_load_config_file_reads_local_yaml(tmp_path):
    path = tmp_path / "orders.yaml"
    path.write_text(VALID_YAML)

    config = load_config_file(path, params={"run_date": "2026-12-05"})

    assert config.dataset.name == "orders"


def test_load_config_file_names_the_missing_file(tmp_path):
    missing = tmp_path / "missing.yaml"

    with pytest.raises(ConfigError) as excinfo:
        load_config_file(missing)

    assert excinfo.value.source == str(missing)
    assert "cannot read config file" in excinfo.value.problems[0]
