#!/usr/bin/env bash
# Sets up the local orchestration environment (upgrade 3) on Linux or WSL Ubuntu.
#
# Two Python environments, both outside the repository, under $GEOPULSE_LOCAL_HOME
# (default ~/geopulse-upgrade3):
#   airflow-venv  Airflow 3.1.3 only, pinned with Airflow's own constraints file, the
#                 same version as the Stage 6 image (infra/airflow/Dockerfile)
#   jobs-venv     what the tasks run: PySpark, dbt with DuckDB and the API's code, with
#                 the repository's pins (analytics/constraints.txt)
# Airflow calls the jobs environment's Python, so the two sets of pins never meet.
#
# Needs: python3.12 with venv, and Java 21 for Spark, e.g. on Ubuntu 24.04:
#   sudo apt-get install -y python3.12-venv openjdk-21-jre-headless
#
#   bash infra/airflow/local/setup.sh
set -euo pipefail

AIRFLOW_VERSION=3.1.3
PYTHON_VERSION=3.12
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
HOME_DIR="${GEOPULSE_LOCAL_HOME:-$HOME/geopulse-upgrade3}"

command -v java >/dev/null || { echo "Java not found (Spark needs Java 21)"; exit 1; }
python${PYTHON_VERSION} -c "import ensurepip" 2>/dev/null || { echo "python${PYTHON_VERSION}-venv not installed"; exit 1; }
mkdir -p "$HOME_DIR"

if [ ! -x "$HOME_DIR/airflow-venv/bin/airflow" ]; then
  echo "== airflow-venv (Airflow $AIRFLOW_VERSION)"
  python${PYTHON_VERSION} -m venv "$HOME_DIR/airflow-venv"
  "$HOME_DIR/airflow-venv/bin/pip" install --quiet --upgrade pip
  "$HOME_DIR/airflow-venv/bin/pip" install --quiet "apache-airflow==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
fi

# pytest for the DAG tests (orchestration/tests/test_dag.py), at analytics/constraints.txt's
# versions; Airflow's constraints pin the rest of what it needs.
if [ ! -x "$HOME_DIR/airflow-venv/bin/pytest" ]; then
  "$HOME_DIR/airflow-venv/bin/pip" install --quiet "pytest==8.4.2" "iniconfig==2.3.1" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
fi

if [ ! -x "$HOME_DIR/jobs-venv/bin/dbt" ]; then
  echo "== jobs-venv (PySpark, dbt, DuckDB)"
  python${PYTHON_VERSION} -m venv "$HOME_DIR/jobs-venv"
  "$HOME_DIR/jobs-venv/bin/pip" install --quiet --upgrade pip
  "$HOME_DIR/jobs-venv/bin/pip" install --quiet \
    -r "$REPO/requirements.txt" -r "$REPO/streaming/requirements.txt" -r "$REPO/analytics/requirements.txt" \
    -c "$REPO/analytics/constraints.txt"
fi

# Spark's Iceberg runtime, the version and checksum Dockerfile.streaming pins.
ICEBERG_JAR=iceberg-spark-runtime-4.0_2.13-1.12.0.jar
ICEBERG_SHA256=3f50e93e8ed322ae0da0e380f1b6c27116404329c62e55f0586697b1b8378306
if [ ! -f "$HOME_DIR/jars/$ICEBERG_JAR" ]; then
  echo "== $ICEBERG_JAR"
  mkdir -p "$HOME_DIR/jars"
  curl -fsSL --retry 3 -o "$HOME_DIR/jars/$ICEBERG_JAR.part" \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.12.0/$ICEBERG_JAR"
  echo "$ICEBERG_SHA256  $HOME_DIR/jars/$ICEBERG_JAR.part" | sha256sum -c --quiet -
  mv "$HOME_DIR/jars/$ICEBERG_JAR.part" "$HOME_DIR/jars/$ICEBERG_JAR"
fi

echo "== versions"
"$HOME_DIR/airflow-venv/bin/airflow" version
"$HOME_DIR/jobs-venv/bin/python" -c "import pyspark, duckdb; print('pyspark', pyspark.__version__, '| duckdb', duckdb.__version__)"
"$HOME_DIR/jobs-venv/bin/python" -c "from importlib.metadata import version; print('dbt-core', version('dbt-core'), '| dbt-duckdb', version('dbt-duckdb'))"
java -version 2>&1 | head -1
echo "ready: $HOME_DIR"
