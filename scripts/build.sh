#!/usr/bin/env bash
# Build the dq-framework wheel and download the matching Deequ JAR into dist/.
#
#   scripts/build.sh                    # wheel + Deequ JAR for Spark 3.5
#   SPARK_VERSION=4.1 scripts/build.sh  # Deequ JAR for Spark 4.1 instead
#   WHEELHOUSE=1 scripts/build.sh       # also download pydeequ and pyyaml wheels (offline clusters)
set -euo pipefail

cd "$(dirname "$0")/.."
SPARK_VERSION="${SPARK_VERSION:-3.5}"
OUT_DIR="dist"

uv build --wheel --out-dir "$OUT_DIR"

coordinate=$(uv run --quiet python -c \
  "from dq_framework import deequ_maven_coordinate; print(deequ_maven_coordinate('$SPARK_VERSION'))")
deequ_version="${coordinate##*:}"
jar="deequ-${deequ_version}.jar"
curl --fail --silent --show-error --location \
  -o "$OUT_DIR/$jar" \
  "https://repo1.maven.org/maven2/com/amazon/deequ/deequ/${deequ_version}/${jar}"

if [[ "${WHEELHOUSE:-0}" == "1" ]]; then
  # NumPy and pandas are left out: Glue, EMR and Databricks already provide them.
  uv pip download --no-deps --dest "$OUT_DIR/wheelhouse" "pydeequ>=1.7,<1.8" "pyyaml>=6.0" 2>/dev/null \
    || python3 -m pip download --no-deps --only-binary=:all: --python-version 3.11 \
         --platform manylinux2014_x86_64 --dest "$OUT_DIR/wheelhouse" "pydeequ>=1.7,<1.8" "pyyaml>=6.0"
fi

echo "Built:"
ls -1 "$OUT_DIR"
