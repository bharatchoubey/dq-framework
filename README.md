# dq-framework

Config-driven data quality checks for any Spark job, powered by [AWS Deequ](https://github.com/awslabs/deequ).

Write your business rules in YAML or JSON, install one wheel, and run them from AWS Glue, EMR,
Databricks, Dataproc, Kubernetes, an on-prem cluster or your laptop:

```python
from dq_framework import DataQualityRunner

result = DataQualityRunner(spark).run(
    "s3://my-bucket/dq/orders.yaml", params={"run_date": "2026-12-05"}
)
result.raise_if_failed()
```

- **Business rules as config:** 21 Deequ constraint types, custom SQL rules, and anomaly detection against history.
- **Flexible filters:** any Spark SQL condition (`OR`, `IN`, `NOT IN`, `BETWEEN`, ...) on the dataset and on each rule.
- **Fails fast:** every config problem (typos, unknown columns, bad SQL) is reported together, before any data is read.
- **One scan:** all Deequ rules for a dataset run in a single pass over the data.
- **Results as tables:** one row per rule and per metric, appended to a catalog table or a path, partitioned by `run_date`.
- **No cloud lock-in:** reads configs and data through Spark, so S3, ADLS, GCS, HDFS and DBFS all work.

## Contents

- [Requirements](#requirements)
- [Installation](#installation)
- [Quick start](#quick-start)
- [Writing a config](#writing-a-config)
- [Using the results](#using-the-results)
- [Running many datasets](#running-many-datasets)
- [Platform setup](#platform-setup)
- [Errors](#errors)
- [Adding a constraint type](#adding-a-constraint-type)
- [Limitations](#limitations)
- [Development](#development)

## Requirements

| | Supported |
|---|---|
| Spark | 3.5 and 4.1, the versions Deequ publishes builds for |
| Python | 3.10 or later |
| Spark session | Classic Spark with JVM access. Spark Connect, including Databricks serverless and shared access mode, is not supported by Deequ. |

| Platform | Notes |
|---|---|
| AWS Glue 5.0 | Spark 3.5, Python 3.11. See [examples/aws_glue](examples/aws_glue/README.md). |
| Amazon EMR 7.x / EMR Serverless | Spark 3.5. Needs a Python 3.10+ virtualenv. See [examples/aws_emr](examples/aws_emr/README.md). |
| Databricks | Dedicated clusters on a Spark 3.5 runtime (e.g. 15.4 LTS). See [examples/databricks](examples/databricks/dq_notebook.py). |
| spark-submit (YARN, Kubernetes, Dataproc, on-prem) | See [examples/spark_submit](examples/spark_submit/README.md). |
| Local | See [examples/local/run_local.py](examples/local/run_local.py). |

## Installation

You need two things on the cluster: the Python wheel and the Deequ JAR for your Spark version.

```bash
scripts/build.sh   # writes dist/dq_framework-0.1.0-py3-none-any.whl and dist/deequ-2.0.21-spark-3.5.jar
```

| Spark | Deequ JAR (Maven coordinate) |
|---|---|
| 3.5 | `com.amazon.deequ:deequ:2.0.21-spark-3.5` |
| 4.1 | `com.amazon.deequ:deequ:2.0.18-spark-4.1` |

The single Deequ JAR is enough; its other Maven dependencies are not needed. In code,
`deequ_maven_coordinate(spark.version)` returns the right coordinate. If the JAR is missing, the
framework stops with a message naming the exact coordinate to attach.

The wheel's only dependencies are `pydeequ` and `pyyaml`. It does not install PySpark.

## Quick start

```python
from dq_framework import DataQualityRunner

runner = DataQualityRunner(spark)

# A config can be a local path, any URI Spark can read, or a dict.
result = runner.run("s3://my-bucket/dq/orders.yaml", params={"run_date": "2026-12-05"})

# Or check a DataFrame in your own pipeline before you write it.
result = runner.run("configs/orders.yaml", df=transformed_df)

print(result.summary())
result.raise_if_failed()  # raises DataQualityFailed if an error-level rule failed
```

```
DQ FAILED for orders (sales_db.orders): 1 error(s), 1 warning(s), 10 passed
  ERROR   orders_core / BR-002: Value: 0.75 does not meet the constraint requirement!
  WARNING no_test_orders / BR-010: Value: 1.0 does not meet the assertion '== 0'
```

## Writing a config

A complete, commented example is in [examples/configs/orders.yaml](examples/configs/orders.yaml)
(and a JSON one in [customers.json](examples/configs/customers.json)). YAML and JSON use the same format.

```yaml
version: 1
dataset:
  name: orders
  source: {type: table, table: sales_db.orders}
  filters: ["dt = '${run_date}'", "status NOT IN ('TEST', 'DRAFT')"]
results:
  sink: table
  table_namespace: dq_results
checks:
  - name: orders_core
    level: error
    constraints:
      - {rule_id: BR-001, type: is_complete, column: order_id}
      - {rule_id: BR-002, type: has_completeness, column: email, assertion: ">= 0.95",
         filter: "channel IN ('online', 'app')"}
custom_sql:
  - {rule_id: BR-010, name: no_future_orders, sql: "SELECT COUNT(*) FROM {table} WHERE order_ts > current_timestamp()", assertion: "== 0"}
anomaly_detection:
  - {rule_id: AN-001, metric: size, strategy: relative_rate_of_change, max_rate_decrease: 0.5}
```

### `dataset`

| Setting | Description |
|---|---|
| `name` | Required. Used in results and in the metrics repository path. |
| `source` | `{type: table, table: db.table}` (any catalog: Hive, Glue, Unity, Iceberg, Delta), or `{type: path, format: parquet, path: s3://..., options: {...}}`. Can be left out if you always pass `df=`. |
| `filters` | Optional. Applied once when the data is read, for example the partition filter. See [Filters](#filters). |
| `cache` | `auto` (default), `true` or `false`. `auto` caches the filtered data only when it is read more than once (Deequ rules plus custom SQL, or several custom SQL rules). |

### Filters

A filter is any Spark SQL condition, written in one of three ways:

```yaml
filters: "region IN ('US', 'CA') OR (region = 'EU' AND country NOT IN ('UK'))"    # one expression
filters: ["dt = '${run_date}'", "status NOT IN ('TEST')"]                          # a list: combined with AND
filters: {any: ["channel = 'online'", {all: ["channel = 'store'", "region = 'US'"]}]}  # groups: any = OR, all = AND
```

Filters can be set on the dataset (`dataset.filters`) and on a single rule (`filter`). A rule
checks the rows matching both. Each part is wrapped in parentheses before it is combined, so an
`OR` never changes the meaning of the rest. The combined filter is stored with every result row.

As in standard SQL, `col NOT IN (...)` and `col <> x` skip rows where `col` is NULL. Add
`OR col IS NULL` if those rows should be included.

### `checks` and constraint types

A check is a named group of constraints with a `level`: `error` (default) fails the run,
`warning` is only reported. Every constraint accepts an optional `rule_id`, `description` and `filter`.

| Type | Required | Optional |
|---|---|---|
| `is_complete` | `column` | |
| `has_completeness` | `column`, `assertion` | |
| `is_unique` | `column` | |
| `has_uniqueness` | `assertion`, `column` or `columns` | |
| `has_distinctness` | `assertion`, `column` or `columns` | |
| `has_size` | `assertion` | |
| `is_contained_in` | `column`, `values` | `assertion` |
| `has_pattern` | `column`, `pattern` (regex) | `assertion` |
| `satisfies` | `expression` (SQL condition) | `name`, `assertion` |
| `has_min` / `has_max` / `has_mean` / `has_sum` | `column`, `assertion` | |
| `has_standard_deviation` | `column`, `assertion` | |
| `has_approx_count_distinct` | `column`, `assertion` | |
| `has_min_length` / `has_max_length` | `column`, `assertion` | |
| `is_non_negative` / `is_positive` | `column` | `assertion` |
| `has_data_type` | `column`, `data_type` (`Null`, `Fractional`, `Integral`, `Boolean`, `String`, `Numeric`) | `assertion` |
| `has_approx_quantile` | `column`, `quantile` (0–1), `assertion` | |

When an optional `assertion` is left out, every row must pass (Deequ's default of `== 1.0`).

### Assertions

`>= 0.95`, `> 0`, `<= 100`, `< 5`, `== 0` (or `= 0`), `!= 0`, and `between 0 and 1` (inclusive).

### `custom_sql`

A query that returns one number, compared against `assertion`. `{table}` is the dataset with the
dataset filter applied. Only `SELECT` and `WITH` queries are allowed.

```yaml
custom_sql:
  - rule_id: BR-202
    name: shipped_orders_have_a_ship_date
    level: warning          # default: error
    sql: "SELECT COUNT(*) FROM {table} WHERE status = 'SHIPPED' AND ship_date IS NULL"
    assertion: "== 0"
```

### `anomaly_detection`

Compares a metric with its history, which is kept in `results.metrics_repository` (any
filesystem path; one `<dataset>/metrics.json` per dataset). Anomaly rules default to `warning`.
The first run has no history, so it passes and starts the history.

| Metric | Column |
|---|---|
| `size` | not used |
| `completeness`, `uniqueness`, `distinctness`, `approx_count_distinct`, `min`, `max`, `mean`, `sum`, `standard_deviation`, `min_length`, `max_length` | required |

| Strategy | Settings |
|---|---|
| `relative_rate_of_change` | `max_rate_decrease` and/or `max_rate_increase` (ratios, e.g. 0.5 and 2.0), optional `order` |
| `absolute_change` | `max_rate_decrease` and/or `max_rate_increase` (absolute differences), optional `order` |
| `simple_threshold` | `lower_bound`, `upper_bound` |
| `batch_normal` | optional `lower_deviation_factor`, `upper_deviation_factor` (default 3.0) |
| `online_normal` | optional `lower_deviation_factor`, `upper_deviation_factor`, `ignore_start_percentage` |

### `results`

| Setting | Description |
|---|---|
| `sink` | `table`, `path` or `none` (default). |
| `table_namespace` | For `table`: the database (or `catalog.database`) to write to. |
| `format` | `parquet` (default), `delta` or `iceberg` (`iceberg` needs `sink: table`). |
| `path` | For `path`: where to write. For `table`: optional external location. |
| `metrics_repository` | Where metric history is kept. Required for anomaly rules. |

### Parameters and tags

`${name}` in any value is replaced from `params={"name": ...}`. A missing parameter is a config
error. `tags` are free-form labels copied to every result row.

## Using the results

```python
result.passed  # False if any error-level rule failed; warnings never fail a run
result.failures  # failed error-level rules (RuleOutcome objects)
result.warnings  # failed warning-level rules
result.summary()  # readable report
result.raise_if_failed()
checks_df, metrics_df = result.as_dataframes()
```

Sinks append two datasets, both partitioned by `run_date`:

- **`dq_check_results`:** one row per rule. Columns: `run_id`, `run_ts`, `run_date`, `dataset`,
  `source_ref`, `rule_source` (`deequ`, `custom_sql`, `anomaly`), `check_name`, `level`, `rule_id`,
  `rule_description`, `constraint`, `status` (`passed`/`failed`), `message`, `effective_filter`, `tags`.
- **`dq_metrics`:** one row per metric Deequ computed. Columns: `run_id`, `run_ts`, `run_date`,
  `dataset`, `source_ref`, `entity`, `instance`, `name`, `value`, `tags`.

```sql
SELECT dataset, rule_id, message
FROM dq_results.dq_check_results
WHERE run_date = current_date() AND status = 'failed' AND level = 'error';
```

To send results somewhere else (a database, a queue, a monitoring tool), pass any object with a
`write(result)` method:

```python
class SlackSink:
    def write(self, result):
        if not result.passed:
            post_to_slack(result.summary())


DataQualityRunner(spark, sink=SlackSink()).run("orders.yaml")
```

## Running many datasets

```python
runner.run_many(["s3://bucket/dq/orders.yaml", "s3://bucket/dq/customers.json"], params=params)
runner.run_prefix("s3://bucket/dq/configs/", params=params)  # every .yaml/.yml/.json in the folder
```

Both run one dataset after another and stop at the first config that raises an error. For
spark-submit, [examples/spark_submit/dq_job.py](examples/spark_submit/dq_job.py) wraps this in a
command-line job that exits with status 1 when an error-level rule fails.

## Platform setup

| Platform | How to attach the wheel and the Deequ JAR |
|---|---|
| Local / tests | `pip install` the wheel; `spark.jars.packages` = `deequ_maven_coordinate(pyspark.__version__)` |
| spark-submit | Wheel in the cluster's Python environment; `--packages com.amazon.deequ:deequ:2.0.21-spark-3.5` |
| AWS Glue 5.0 | `--additional-python-modules <wheel on S3>`, `--extra-jars <Deequ JAR on S3>` |
| EMR / EMR Serverless | Python 3.11 virtualenv via `--archives` / `spark.archives`, Deequ via `--jars` |
| Databricks | Wheel as a cluster library, Deequ as a Maven library, on a dedicated cluster |

Step-by-step guides are in [examples/](examples).

## Errors

All errors derive from `DQError`.

| Error | Raised when |
|---|---|
| `ConfigError` | The config is invalid. `problems` lists every issue with its location, e.g. `checks[0].constraints[1].column: ...`. |
| `DeequSetupError` | Unsupported Spark version, Spark Connect session, or the Deequ JAR is missing. |
| `SourceError` | The table or path cannot be read. |
| `SinkError` | Results cannot be written. |
| `DataQualityFailed` | Raised by `raise_if_failed()`. The full result is in `.result`. |

To check config files in CI without Spark, `load_config_file(path)` validates the structure.

## Adding a constraint type

```python
from dq_framework.spark.constraints import ConstraintType, register_constraint

register_constraint(
    "has_entropy",
    ConstraintType(
        lambda check, c, assertion: check.hasEntropy(c.column, assertion),
        required=("column", "assertion"),
    ),
)
```

The builder receives the PyDeequ `Check`, the configured constraint, and its parsed assertion
(`None` if not set), and returns the `Check` with the constraint added. Settings other than
`column`, `assertion`, `filter`, `rule_id` and `description` are available in `c.args`.

## Limitations

- **Anomaly history timestamps:** each history point is stamped with the run time, so re-running an old partition adds it as the newest point.
- **Concurrent writers:** two jobs writing the same dataset's metrics repository at the same moment can overwrite each other (a limitation of Deequ's file-based repository).
- **Filtered metrics:** Deequ metrics don't record their filter, so two rules on the same column with different filters produce metrics that look the same. Rule results are unaffected.
- **Delta and Iceberg sinks:** use standard Spark writers but are not covered by the local test suite.
- **PyDeequ output:** PyDeequ prints `Python Callback server started!` to stdout on each run.

## Development

```bash
uv venv --python 3.11
uv pip install -e ".[dev]"
.venv/bin/ruff check . && .venv/bin/ruff format --check .
.venv/bin/mypy
.venv/bin/pytest                    # unit + integration (needs Java 11 or 17)
.venv/bin/pytest tests/unit         # fast, no Spark
```

- **Integration tests:** they start a local Spark session and download the Deequ JAR on the first run.
- **Offline runs:** set `DEEQU_JAR=/path/to/deequ-2.0.21-spark-3.5.jar` to skip the download.
- **Driver address:** if Spark can't start because of your machine's hostname or VPN, set `SPARK_LOCAL_IP=127.0.0.1`.

The code is split into `core/` (pure Python: config, filters, assertions, results) and `spark/`
(everything that touches Spark or Deequ). A test makes sure `core/` never imports Spark.
