"""AWS Glue 5.0 job that runs DQ configs. See README.md in this folder for the job parameters.

--config_path is one config file, or a folder (ending in "/") whose configs are all run.
"""

import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession

from dq_framework import DataQualityRunner

args = getResolvedOptions(sys.argv, ["config_path", "run_date"])
spark = SparkSession.builder.getOrCreate()
runner = DataQualityRunner(spark)
params = {"run_date": args["run_date"]}

if args["config_path"].endswith("/"):
    results = runner.run_prefix(args["config_path"], params)
else:
    results = [runner.run(args["config_path"], params)]

for result in results:
    result.raise_if_failed()
