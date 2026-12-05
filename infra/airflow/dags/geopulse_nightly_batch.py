import pendulum

from airflow.sdk import DAG
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import (
    SparkKubernetesOperator,
)


with DAG(
    dag_id="geopulse_nightly_batch",
    description="Run bounded GeoPulse Spark analytics over the previous 30 complete UTC days.",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={"days": 30, "busiest_limit": 10},
    tags=["geopulse", "phase7"],
) as dag:
    SparkKubernetesOperator(
        task_id="run_spark_batch",
        namespace="geopulse",
        application_file="/opt/airflow/dags/phase7/spark-batch.yaml",
        kubernetes_conn_id="kubernetes_default",
        reattach_on_restart=True,
        delete_on_termination=True,
        get_logs=True,
        log_events_on_failure=True,
        startup_timeout_seconds=600,
        random_name_suffix=True,
    )
