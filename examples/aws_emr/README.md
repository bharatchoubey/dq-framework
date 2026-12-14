# Amazon EMR and EMR Serverless

Use the generic job script in [`../spark_submit/dq_job.py`](../spark_submit/dq_job.py).

EMR 7.x runs Spark 3.5 but defaults to Python 3.9, and dq-framework needs Python 3.10 or later.
Ship a Python 3.11 virtualenv with the job:

```bash
# Build on Amazon Linux 2023 (e.g. in a container) so binaries match the cluster.
python3.11 -m venv dq_venv && source dq_venv/bin/activate
pip install venv-pack dq_framework-0.1.0-py3-none-any.whl
venv-pack -f -o dq_venv.tar.gz
aws s3 cp dq_venv.tar.gz s3://my-bucket/libs/
```

## EMR Serverless

```bash
aws emr-serverless start-job-run \
  --application-id <app-id> --execution-role-arn <role-arn> \
  --job-driver '{"sparkSubmit": {
      "entryPoint": "s3://my-bucket/jobs/dq_job.py",
      "entryPointArguments": ["--config", "s3://my-bucket/dq/orders.yaml", "--param", "run_date=2026-12-05"],
      "sparkSubmitParameters": "--conf spark.jars=s3://my-bucket/libs/deequ-2.0.21-spark-3.5.jar --conf spark.archives=s3://my-bucket/libs/dq_venv.tar.gz#environment --conf spark.emr-serverless.driverEnv.PYSPARK_DRIVER_PYTHON=./environment/bin/python --conf spark.emr-serverless.driverEnv.PYSPARK_PYTHON=./environment/bin/python --conf spark.executorEnv.PYSPARK_PYTHON=./environment/bin/python"
  }}'
```

## EMR on EC2 (step)

```bash
spark-submit --deploy-mode cluster \
  --jars s3://my-bucket/libs/deequ-2.0.21-spark-3.5.jar \
  --archives s3://my-bucket/libs/dq_venv.tar.gz#environment \
  --conf spark.yarn.appMasterEnv.PYSPARK_PYTHON=./environment/bin/python \
  --conf spark.executorEnv.PYSPARK_PYTHON=./environment/bin/python \
  s3://my-bucket/jobs/dq_job.py --config s3://my-bucket/dq/orders.yaml --param run_date=2026-12-05
```

Enable "Use AWS Glue Data Catalog for table metadata" on the cluster to read Glue catalog tables.
