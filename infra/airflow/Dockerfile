FROM apache/airflow:3.1.3-python3.12

ARG AIRFLOW_VERSION=3.1.3
ARG PYTHON_VERSION=3.12

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow-providers-cncf-kubernetes==10.9.0" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY --chown=airflow:root infra/airflow/dags/geopulse_nightly_batch.py /opt/airflow/dags/
COPY --chown=airflow:root infra/kubernetes/phase7/spark-batch.yaml /opt/airflow/dags/phase7/
