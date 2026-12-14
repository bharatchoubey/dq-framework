"""Try dq-framework on your laptop: `python examples/local/run_local.py` (needs Java 11 or 17).

The first run downloads the Deequ JAR from Maven Central.
"""

import pyspark
from pyspark.sql import SparkSession

from dq_framework import DataQualityRunner, deequ_maven_coordinate

spark = (
    SparkSession.builder.master("local[*]")
    .config("spark.jars.packages", deequ_maven_coordinate(pyspark.__version__))
    .config("spark.jars.excludes", "net.sourceforge.f2j:arpack_combined_all")
    .getOrCreate()
)

orders = spark.createDataFrame(
    [
        (1, "US", "NEW", 10.0, "a@example.com"),
        (2, "US", "SHIPPED", 25.5, None),
        (3, "EU", "NEW", -1.0, "c@example.com"),
        (4, "EU", "CANCELLED", 99.9, "d@example.com"),
    ],
    ["order_id", "region", "status", "amount", "email"],
)

config = {
    "version": 1,
    "dataset": {"name": "orders", "filters": "region IN ('US', 'EU')"},
    "checks": [
        {
            "name": "orders_core",
            "constraints": [
                {"rule_id": "BR-001", "type": "is_unique", "column": "order_id"},
                {"rule_id": "BR-002", "type": "is_non_negative", "column": "amount"},
                {
                    "rule_id": "BR-003",
                    "type": "is_complete",
                    "column": "email",
                    "filter": "region = 'EU'",
                },
            ],
        }
    ],
    "custom_sql": [
        {
            "rule_id": "BR-010",
            "name": "few_cancellations",
            "level": "warning",
            "sql": "SELECT AVG(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) FROM {table}",
            "assertion": "< 0.2",
        }
    ],
}

result = DataQualityRunner(spark).run(config, df=orders)
print(result.summary())
result.as_dataframes()[0].select("rule_id", "level", "status", "message").show(truncate=False)
spark.stop()
