# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality checks with dq-framework
# MAGIC
# MAGIC Cluster requirements:
# MAGIC - **Dedicated (single user) access mode.** Serverless and standard (shared) access mode use
# MAGIC   Spark Connect, which Deequ cannot run on.
# MAGIC - A Spark 3.5 runtime, e.g. Databricks Runtime 15.4 LTS or 16.4 LTS.
# MAGIC - Libraries: the `dq_framework` wheel, and the Maven package
# MAGIC   `com.amazon.deequ:deequ:2.0.21-spark-3.5`.

# COMMAND ----------

from dq_framework import DataQualityRunner

dbutils.widgets.text("config_path", "/Volumes/main/dq/configs/orders.yaml")  # noqa: F821
dbutils.widgets.text("run_date", "2026-12-05")  # noqa: F821

# COMMAND ----------

result = DataQualityRunner(spark).run(  # noqa: F821
    dbutils.widgets.get("config_path"),  # noqa: F821
    params={"run_date": dbutils.widgets.get("run_date")},  # noqa: F821
)
print(result.summary())

# COMMAND ----------

checks_df, metrics_df = result.as_dataframes()
display(checks_df)  # noqa: F821

# COMMAND ----------

# Fail the job (and the workflow task) if an error-level rule failed.
result.raise_if_failed()
