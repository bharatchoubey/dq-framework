# AWS Glue 5.0

1. Build the wheel and download the Deequ JAR: `scripts/build.sh` (writes to `dist/`).
2. Upload `dist/dq_framework-0.1.0-py3-none-any.whl`, `dist/deequ-2.0.21-spark-3.5.jar`,
   `glue_job.py` and your configs to S3.
3. Create a Spark job with **Glue version 5.0** and `glue_job.py` as the script, with these job parameters:

| Key | Value |
|---|---|
| `--additional-python-modules` | `s3://my-bucket/libs/dq_framework-0.1.0-py3-none-any.whl` |
| `--extra-jars` | `s3://my-bucket/libs/deequ-2.0.21-spark-3.5.jar` |
| `--enable-glue-datacatalog` | `true` |
| `--config_path` | `s3://my-bucket/dq/configs/orders.yaml` (or a folder ending in `/`) |
| `--run_date` | `2026-12-05` |

The job fails when an error-level rule fails, so Glue triggers and workflows can react to it.

## IAM

The job role needs:

- read access to the source tables (Glue Data Catalog and their S3 or Lake Formation locations)
- read access to the configs
- write access to the results location and the metrics repository prefix
- `glue:CreateTable`, `glue:UpdateTable`, `glue:GetTable` and `glue:BatchCreatePartition` on the
  results database, when `results.sink` is `table`

## Jobs in a VPC without internet access

`--additional-python-modules` installs `pydeequ` and `pyyaml` from PyPI. Without internet
access, build a wheelhouse with `WHEELHOUSE=1 scripts/build.sh`, upload the wheels, and list them
all in `--additional-python-modules`. NumPy and pandas already come with Glue 5.0.
