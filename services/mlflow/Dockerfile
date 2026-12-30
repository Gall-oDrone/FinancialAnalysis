# Financial Analysis — local MLflow tracking server (docker-compose profile `mlops`)
# Build from repository root: docker build -f services/mlflow/Dockerfile .
#
# Backend store : Postgres (compose service `mlflow-postgres`)
# Artifact store: S3 (MLFLOW_ARTIFACTS_DESTINATION, e.g. s3://<bucket>/mlflow) proxied through
#                 the server (--serve-artifacts) so clients only need the tracking URI;
#                 falls back to the local volume /mlflow/artifacts when no S3 destination is set.

FROM python:3.11-slim-bookworm

ARG MLFLOW_VERSION=3.18.0
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MLFLOW_VERSION=${MLFLOW_VERSION}

RUN apt-get update && apt-get install -y --no-install-recommends curl libpq5 \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir "mlflow==${MLFLOW_VERSION}" psycopg2-binary boto3

COPY services/mlflow/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh \
    && useradd --create-home --uid 1000 mlflow \
    && mkdir -p /mlflow/artifacts \
    && chown -R mlflow:mlflow /mlflow

USER mlflow
WORKDIR /mlflow
EXPOSE 5000

HEALTHCHECK --interval=30s --timeout=5s --start-period=40s --retries=5 \
    CMD curl -fsS http://localhost:5000/health || exit 1

ENTRYPOINT ["/entrypoint.sh"]
