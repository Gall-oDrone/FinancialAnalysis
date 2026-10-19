#!/bin/bash
# Start Jupyter with token auth and live mounts for notebooks/ and src/.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${REPO_ROOT}/.env"

echo "Starting Jupyter Notebook server with token authentication..."
echo "=========================================="

TOKEN=$(openssl rand -hex 32)

echo "Access Jupyter at: http://localhost:8888/?token=$TOKEN"
echo "Token: $TOKEN"
echo "Repo: ${REPO_ROOT}"
echo "Press Ctrl+C to stop."
echo "=========================================="

ENV_ARGS=()
ENV_MOUNT_DIR=""
cleanup() { [[ -n "${ENV_MOUNT_DIR}" ]] && rm -rf "${ENV_MOUNT_DIR}"; }
trap cleanup EXIT
if [[ -f "${ENV_FILE}" ]]; then
  # Container runs as uid 1000; a 600-mode host .env is unreadable if mounted directly
  # (PermissionError in load_dotenv). Mount a readable temp copy instead.
  ENV_MOUNT_DIR="$(mktemp -d)"
  install -m 0644 "${ENV_FILE}" "${ENV_MOUNT_DIR}/.env"
  ENV_ARGS=(--env-from-file "${ENV_FILE}" -v "${ENV_MOUNT_DIR}/.env:/app/.env:ro")
fi

docker compose run --rm \
  -p 8888:8888 \
  -v "${REPO_ROOT}/WebScraping:/app/WebScraping" \
  -v "${REPO_ROOT}/Storage:/app/Storage" \
  -v "${REPO_ROOT}/BitsoApi:/app/BitsoApi" \
  -v "${REPO_ROOT}/src:/app/src" \
  -v "${REPO_ROOT}/notebooks:/app/notebooks" \
  -v "${REPO_ROOT}/logs:/app/logs" \
  -v "${REPO_ROOT}/data:/app/data" \
  -e PYTHONPATH=/app/src:/app/Storage:/app \
  "${ENV_ARGS[@]}" \
  scraper bash -c "
    cd /app &&
    pip install notebook 'openai>=1.0.0' -q &&
    python -m notebook \
      --ip=0.0.0.0 \
      --port=8888 \
      --no-browser \
      --allow-root \
      --notebook-dir=/app \
      --NotebookApp.token='$TOKEN'
  "
