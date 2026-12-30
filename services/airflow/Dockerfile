# Financial Analysis — local Apache Airflow image (docker-compose profile `airflow`)
# Build from repository root: docker build -f services/airflow/Dockerfile .
#
# Only used for local development / DAG testing. On EKS the DAGs run on the official Helm chart
# image (see k8s/airflow/values-development.yaml) which already bundles the cncf-kubernetes provider.

ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

COPY services/airflow/requirements.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
