"""Run DQ configs from spark-submit: YARN, Kubernetes, Dataproc, EMR or on-prem clusters.

    spark-submit --packages com.amazon.deequ:deequ:2.0.21-spark-3.5 dq_job.py \
        --config s3://my-bucket/dq/orders.yaml --param run_date=2026-12-05

Exits with status 1 if any error-level rule fails, so schedulers mark the job as failed.
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import SparkSession

from dq_framework import DataQualityRunner


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run data quality checks with dq-framework.")
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--config", action="append", help="Config file or URI. Repeatable.")
    target.add_argument("--prefix", help="Run every .yaml/.yml/.json config in this folder or URI.")
    parser.add_argument(
        "--param", action="append", default=[], metavar="NAME=VALUE", help="Fills ${NAME}."
    )
    parser.add_argument(
        "--no-fail", action="store_true", help="Exit 0 even when error-level rules fail."
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    params = dict(item.split("=", 1) for item in args.param)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    spark = SparkSession.builder.appName("dq-framework").getOrCreate()
    runner = DataQualityRunner(spark)
    if args.prefix:
        results = runner.run_prefix(args.prefix, params)
    else:
        results = runner.run_many(args.config, params)

    failed = [result.dataset for result in results if not result.passed]
    if failed and not args.no_fail:
        print(f"Data quality failed for: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
