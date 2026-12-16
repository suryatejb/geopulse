# Airflow for the nightly lake batch (Stage 6). Built from the repository root:
#   docker build -f infra/airflow/Dockerfile -t geopulse-airflow:<tag> .
#
# Providers, pinned with Airflow's own constraints file for 3.1.3:
#   cncf-kubernetes  SparkKubernetesOperator (starts a SparkApplication, follows its driver)
#   fab              the user-name-and-password sign-in with a read-only public role
#                    (webserver_config.py); the default "simple" sign-in has no read-only
#                    mode without a password
# The SparkApplication files the DAG uses are NOT baked in: they come from a ConfigMap
# (infra/kubernetes/eks/airflow), so they can change without rebuilding this image.
FROM apache/airflow:3.1.3-python3.12

ARG AIRFLOW_VERSION=3.1.3
ARG PYTHON_VERSION=3.12

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "apache-airflow-providers-cncf-kubernetes==10.9.0" \
    "apache-airflow-providers-fab==3.0.1" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY --chown=airflow:root infra/airflow/webserver_config.py /opt/airflow/webserver_config.py
COPY --chown=airflow:root infra/airflow/dags/geopulse_nightly_batch.py /opt/airflow/dags/
