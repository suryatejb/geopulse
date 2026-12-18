#!/usr/bin/env bash
# Runs Airflow 3.1.3 locally for the daily pipeline (upgrade 3), on Linux or WSL Ubuntu.
#
#   bash infra/airflow/local/airflow.sh start     # migrate the database, create the pool, start
#   bash infra/airflow/local/airflow.sh status
#   bash infra/airflow/local/airflow.sh stop      # stops only the processes this script started
#   bash infra/airflow/local/airflow.sh airflow dags list    # any Airflow command, same settings
#   bash infra/airflow/local/airflow.sh job orchestration.simulate day 2026-01-01   # a pipeline job
#   bash infra/airflow/local/airflow.sh trigger 2026-01-01   # the run for one day (trigger_day.py)
#   bash infra/airflow/local/airflow.sh records              # what Airflow recorded about the runs
#
# Airflow 3 runs as four processes: the scheduler (with the LocalExecutor, which starts the
# tasks), the dag-processor (parses DAG files), the triggerer (runs deferred work, here the
# Deadline Alert callback) and the API server (the UI, and the API tasks report to).
# Everything Airflow writes stays in $GEOPULSE_LOCAL_HOME/airflow, outside the repository:
# its SQLite database, airflow.cfg (with a generated JWT secret) and the generated admin
# password file. The API server listens on 127.0.0.1 only.
#
# SQLite allows one writer at a time, so parallelism is 2; the pipeline's pool
# (geopulse_lake, 1 slot) runs one Spark or dbt job at a time anyway.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
HOME_DIR="${GEOPULSE_LOCAL_HOME:-$HOME/geopulse-upgrade3}"
AIRFLOW="$HOME_DIR/airflow-venv/bin/airflow"
PORT="${GEOPULSE_AIRFLOW_PORT:-8080}"

export AIRFLOW_HOME="$HOME_DIR/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$REPO/orchestration/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://127.0.0.1:$PORT/execution/"
export AIRFLOW__API__BASE_URL="http://127.0.0.1:$PORT"
export AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT=False
export AIRFLOW__LOGGING__BASE_LOG_FOLDER="$AIRFLOW_HOME/logs"
export PYTHONPATH="$REPO"
export GEOPULSE_PIPELINE_HOME="${GEOPULSE_PIPELINE_HOME:-$HOME_DIR/data}"
export GEOPULSE_JOBS_PYTHON="$HOME_DIR/jobs-venv/bin/python"
export GEOPULSE_ICEBERG_JAR="${GEOPULSE_ICEBERG_JAR:-$HOME_DIR/jars/iceberg-spark-runtime-4.0_2.13-1.12.0.jar}"

RUN="$AIRFLOW_HOME/run"
PROCESSES=(scheduler dag-processor triggerer api-server)

running() { [ -f "$RUN/$1.pid" ] && kill -0 "$(cat "$RUN/$1.pid")" 2>/dev/null; }

start() {
  mkdir -p "$RUN" "$GEOPULSE_PIPELINE_HOME"
  "$AIRFLOW" db migrate >"$RUN/db-migrate.log" 2>&1
  "$AIRFLOW" pools set geopulse_lake 1 "One Spark or dbt job at a time" >/dev/null
  for name in "${PROCESSES[@]}"; do
    if running "$name"; then echo "$name already running"; continue; fi
    case "$name" in
      api-server) args=(api-server --host 127.0.0.1 --port "$PORT" --workers 1) ;;
      *) args=("$name") ;;
    esac
    nohup "$AIRFLOW" "${args[@]}" >"$RUN/$name.log" 2>&1 &
    echo $! >"$RUN/$name.pid"
    echo "started $name (pid $!)"
  done
}

stop() {
  for name in "${PROCESSES[@]}"; do
    if running "$name"; then
      pid="$(cat "$RUN/$name.pid")"
      kill "$pid"
      for _ in $(seq 30); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
      kill -0 "$pid" 2>/dev/null && { echo "$name (pid $pid) did not stop; sending SIGKILL"; kill -9 "$pid"; }
      echo "stopped $name"
    fi
    rm -f "$RUN/$name.pid"
  done
}

status() {
  for name in "${PROCESSES[@]}"; do
    if running "$name"; then echo "$name running (pid $(cat "$RUN/$name.pid"))"; else echo "$name stopped"; fi
  done
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  airflow) shift; exec "$AIRFLOW" "$@" ;;
  job) shift; cd "$REPO"; exec "$GEOPULSE_JOBS_PYTHON" -m "$@" ;;
  trigger) shift; exec "$HOME_DIR/airflow-venv/bin/python" "$REPO/infra/airflow/local/trigger_day.py" "$@" ;;
  records) shift; exec python3 -m orchestration.records --db "$AIRFLOW_HOME/airflow.db" "$@" ;;
  *) echo "usage: $0 start|stop|status|airflow <command>|job <module> <args>|trigger DAY|records"; exit 2 ;;
esac
