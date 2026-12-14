import shutil
from pathlib import Path

import pytest

from dq_framework import ConfigError, DataQualityFailed, DataQualityRunner, DQResult
from dq_framework import runner as runner_module
from dq_framework.spark.reading import _list_with_hadoop

pytestmark = pytest.mark.integration

EXAMPLE_CONFIG = Path(__file__).parent / "configs" / "orders.yaml"


class InMemorySink:
    def __init__(self):
        self.results: list[DQResult] = []

    def write(self, result):
        self.results.append(result)


@pytest.fixture
def params(tmp_path):
    return {"run_date": "2026-12-05", "metrics_repository": str(tmp_path / "metrics")}


@pytest.fixture
def sink():
    return InMemorySink()


def minimal_config(**overrides):
    config = {
        "version": 1,
        "dataset": {"name": "orders", "source": {"type": "table", "table": "sales_db.orders"}},
        "checks": [{"name": "core", "constraints": [{"type": "is_unique", "column": "order_id"}]}],
    }
    config.update(overrides)
    return config


def test_example_config_end_to_end(spark, orders_table, sink, params):
    result = DataQualityRunner(spark, sink=sink).run(str(EXAMPLE_CONFIG), params=params)

    outcomes = {o.rule_id: o for o in result.outcomes}
    assert set(outcomes) == {"BR-001", "BR-002", "BR-003", "BR-004", "BR-101", "BR-010", "AN-001"}
    assert result.passed  # only the warning-level rule fails
    assert [o.rule_id for o in result.warnings] == ["BR-101"]
    assert outcomes["BR-001"].filter == "(dt = DATE'2026-12-05') AND (status NOT IN ('DRAFT'))"
    assert result.source_ref == "sales_db.orders"
    assert result.tags == {"team": "sales"}
    assert sink.results == [result]


def test_dataframe_overrides_the_configured_source(spark, orders_df, sink):
    config = minimal_config(
        dataset={"name": "orders", "source": {"type": "table", "table": "no.such"}}
    )

    result = DataQualityRunner(spark, sink=sink).run(config, df=orders_df)

    assert result.passed
    assert result.source_ref == "dataframe"


def test_failed_run_can_stop_the_job(spark, orders_table, sink):
    config = minimal_config(
        checks=[{"name": "core", "constraints": [{"type": "is_complete", "column": "country"}]}]
    )
    result = DataQualityRunner(spark, sink=sink).run(config)

    with pytest.raises(DataQualityFailed, match="DQ FAILED for orders"):
        result.raise_if_failed()


def test_all_problems_are_reported_together_before_anything_runs(
    spark, orders_table, sink, tmp_path
):
    config_path = tmp_path / "broken.yaml"
    config_path.write_text(
        """
version: 1
dataset: {name: orders, source: {type: table, table: sales_db.orders}}
results: {metrics_repository: %s}
checks:
  - name: core
    constraints: [{type: is_complete, column: countryy}]
custom_sql:
  - {name: typo, sql: "SELECT COUNT(*) FROM {table} WHERE colour = 1", assertion: "== 0"}
anomaly_detection:
  - {metric: size, strategy: batch_normal}
"""
        % (tmp_path / "metrics")
    )

    with pytest.raises(ConfigError) as excinfo:
        DataQualityRunner(spark, sink=sink).run(str(config_path))

    assert excinfo.value.source == str(config_path)
    assert [p.split(":")[0] for p in excinfo.value.problems] == [
        "checks[0].constraints[0]",
        "custom_sql[0].sql",
    ]
    assert sink.results == []
    assert not (tmp_path / "metrics").exists()


def test_results_go_to_the_sink_named_in_the_config(spark, orders_table, tmp_path):
    config = minimal_config(results={"sink": "path", "path": str(tmp_path / "results")})

    DataQualityRunner(spark).run(config)

    assert spark.read.parquet(str(tmp_path / "results" / "dq_check_results")).count() == 1


def test_custom_sql_only_configs_do_not_need_deequ(spark, orders_table, sink, monkeypatch):
    def deequ_not_available(spark):
        raise AssertionError("Deequ should not be needed")

    monkeypatch.setattr(runner_module, "ensure_deequ_ready", deequ_not_available)
    config = minimal_config(
        checks=[],
        custom_sql=[{"name": "rows", "sql": "SELECT COUNT(*) FROM {table}", "assertion": "> 0"}],
    )

    assert DataQualityRunner(spark, sink=sink).run(config).passed


def test_run_prefix_runs_every_config_in_a_folder(spark, orders_table, sink, params, tmp_path):
    folder = tmp_path / "configs"
    folder.mkdir()
    shutil.copy(EXAMPLE_CONFIG, folder / "orders.yaml")
    (folder / "orders_copy.yml").write_text(EXAMPLE_CONFIG.read_text().replace("orders_core", "x"))
    (folder / "README.md").write_text("not a config")

    results = DataQualityRunner(spark, sink=sink).run_prefix(str(folder), params=params)

    assert len(results) == 2
    assert len(sink.results) == 2


def test_run_prefix_with_no_configs_is_an_error(spark, tmp_path):
    with pytest.raises(ConfigError, match="no .yaml, .yml or .json config files found"):
        DataQualityRunner(spark).run_prefix(str(tmp_path))


def test_hadoop_listing_returns_uris_that_can_be_read_back(
    spark, orders_table, sink, params, tmp_path
):
    shutil.copy(EXAMPLE_CONFIG, tmp_path / "orders.yaml")

    (uri,) = _list_with_hadoop(spark, str(tmp_path))
    result = DataQualityRunner(spark, sink=sink).run(uri, params=params)

    assert uri.startswith("file:")
    assert result.passed
