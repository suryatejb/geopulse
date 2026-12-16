"""Nightly lake batch: batch analytics over the archived pings, then snapshot expiry.

Each task starts one SparkApplication through the Spark Operator. The SparkApplication
files are not in this image: they are mounted from a ConfigMap at TEMPLATE_FOLDER
(spark-batch.yaml, spark-maintenance.yaml), so the Spark image, the lake's location and
the resources can change without rebuilding Airflow. Airflow fills in the {{ ... }}
parts of those files for each run.

Parameters (a manual run can override them, e.g. with
`airflow dags trigger geopulse_nightly_batch --conf '{"days": 1, "end_date": "2026-12-16"}'`):
  days           how many UTC days the batch covers, ending on end_date (1-30)
  end_date       last day covered; empty = the day before the run (yesterday)
  busiest_limit  how many of the busiest cells to keep
  older_than_minutes, retain_last   snapshot expiry (see streaming/lake_maintenance.py)

Schedule: 02:00 UTC every night by default (a cron string, which Airflow 3 turns into a
trigger timetable). Note that switching the DAG on starts one run at once for the most
recent 02:00 that has already passed, even with catchup=False. The EKS deployment sets
GEOPULSE_BATCH_SCHEDULE=none: its cluster lives about two hours a session, so a nightly
schedule would never fire there and would only add that unplanned run at deploy time.
There the DAG runs only when triggered.
"""

import os
from datetime import timedelta

import pendulum

from airflow.sdk import DAG, Param
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import (
    SparkKubernetesOperator,
)

TEMPLATE_FOLDER = "/opt/airflow/spark-templates"
SCHEDULE = os.getenv("GEOPULSE_BATCH_SCHEDULE", "0 2 * * *").strip()


def report_end_date(params, dag_run) -> str:
    """The batch's last day: the end_date parameter, else the day before the run."""
    if params.get("end_date"):
        return pendulum.parse(params["end_date"]).date().isoformat()
    run_time = dag_run.data_interval_end or dag_run.run_after
    return (run_time - timedelta(days=1)).date().isoformat()


with DAG(
    dag_id="geopulse_nightly_batch",
    description="Batch analytics over the lake for the last complete UTC days, then snapshot expiry.",
    schedule=None if SCHEDULE.lower() in ("", "none") else SCHEDULE,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    template_searchpath=[TEMPLATE_FOLDER],
    user_defined_macros={"report_end_date": report_end_date},
    params={
        "days": Param(30, type="integer", minimum=1, maximum=30),
        "end_date": Param(None, type=["null", "string"], format="date"),
        "busiest_limit": Param(10, type="integer", minimum=1, maximum=100),
        "older_than_minutes": Param(1440, type="integer", minimum=0, maximum=43200),
        "retain_last": Param(10, type="integer", minimum=1, maximum=1000),
    },
    tags=["geopulse", "lake"],
) as dag:
    common = dict(
        namespace="geopulse",
        kubernetes_conn_id="kubernetes_default",
        reattach_on_restart=True,
        delete_on_termination=True,
        get_logs=True,
        log_events_on_failure=True,
        startup_timeout_seconds=600,
        random_name_suffix=True,
    )
    batch = SparkKubernetesOperator(
        task_id="run_spark_batch",
        application_file="spark-batch.yaml",
        **common,
    )
    maintenance = SparkKubernetesOperator(
        task_id="expire_snapshots",
        application_file="spark-maintenance.yaml",
        **common,
    )
    batch >> maintenance
