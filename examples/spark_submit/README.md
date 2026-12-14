# spark-submit (YARN, Kubernetes, Dataproc, on-prem)

`dq_job.py` is a ready-to-use job script. Install the wheel into the Python environment
your executors use, attach the Deequ JAR, and point the job at one or more configs.

```bash
pip install dq_framework-0.1.0-py3-none-any.whl

spark-submit \
  --packages com.amazon.deequ:deequ:2.0.21-spark-3.5 \
  dq_job.py \
  --config s3://my-bucket/dq/orders.yaml \
  --config s3://my-bucket/dq/customers.json \
  --param run_date=2026-12-05
```

Run every config in a folder instead:

```bash
spark-submit --packages com.amazon.deequ:deequ:2.0.21-spark-3.5 \
  dq_job.py --prefix gs://my-bucket/dq/configs/ --param run_date=2026-12-05
```

- No internet access on the cluster? Download the JAR once and use `--jars deequ-2.0.21-spark-3.5.jar`.
  The single Deequ JAR is enough; its other Maven dependencies are not needed.
- Can't install packages on the nodes? Ship a packed virtualenv with
  `--archives venv.tar.gz#environment` and `PYSPARK_PYTHON=./environment/bin/python`.
- The job exits with status 1 when an error-level rule fails. Add `--no-fail` to only report.
