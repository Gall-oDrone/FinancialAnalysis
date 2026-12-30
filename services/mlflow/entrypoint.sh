#!/bin/bash
# MLflow tracking server entrypoint.
#   MLFLOW_BACKEND_STORE_URI       postgresql+psycopg2://user:pass@host:5432/db (required)
#   MLFLOW_ARTIFACTS_DESTINATION   s3://bucket/prefix (optional; local volume when unset/invalid)
#   MLFLOW_SERVER_WORKERS          gunicorn workers (default 2)
set -euo pipefail

BACKEND="${MLFLOW_BACKEND_STORE_URI:?MLFLOW_BACKEND_STORE_URI is required}"
DEST="${MLFLOW_ARTIFACTS_DESTINATION:-}"
WORKERS="${MLFLOW_SERVER_WORKERS:-2}"

# "s3:///mlflow" happens when AWS_DEFAULT_BUCKET is empty in .env -> treat as unset.
if [[ -z "${DEST}" || "${DEST}" == s3:///* ]]; then
  DEST="/mlflow/artifacts"
  echo "MLflow: no S3 artifact destination configured; using local volume ${DEST}"
else
  echo "MLflow: artifacts -> ${DEST}"
fi

echo "MLflow ${MLFLOW_VERSION:-} starting (backend: ${BACKEND%%@*}@…)"

# MLflow >= 3 rejects Host headers other than localhost/private IPs (DNS-rebinding guard).
# In-network clients call the server as http://mlflow:5000, so allow the compose hostnames.
ALLOWED_HOSTS="${MLFLOW_ALLOWED_HOSTS:-localhost,127.0.0.1,mlflow,mlflow:5000,financial_mlflow,host.docker.internal}"

exec mlflow server \
  --host 0.0.0.0 \
  --port 5000 \
  --workers "${WORKERS}" \
  --backend-store-uri "${BACKEND}" \
  --artifacts-destination "${DEST}" \
  --serve-artifacts \
  --allowed-hosts "${ALLOWED_HOSTS}" \
  "$@"
