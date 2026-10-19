#!/bin/bash
# Start Jupyter with live mounts for notebooks/ and src/ (required for DataIngestion fixes).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${REPO_ROOT}/.env"

echo "Starting Jupyter Notebook server..."
echo "=========================================="
echo "Repo: ${REPO_ROOT}"
echo "Jupyter: http://localhost:8888/jupyter/tree"
echo "Notebook: http://localhost:8888/jupyter/notebooks/notebooks/ingestion/DataIngestion-Text.ipynb"
if [[ -f "${ENV_FILE}" ]]; then
  echo "Env file: ${ENV_FILE}"
else
  echo "Warning: .env not found — copy env.example to .env and set AWS/Postgres vars."
fi
echo "Press Ctrl+C to stop."
echo "=========================================="

# Container runs as appuser (uid 1000); ensure mounted logs/ and data/ dirs are writable
mkdir -p "${REPO_ROOT}/logs" "${REPO_ROOT}/data"
chmod a+rwx "${REPO_ROOT}/logs" "${REPO_ROOT}/data" 2>/dev/null || true

ENV_ARGS=()
ENV_MOUNT_DIR=""
cleanup() { [[ -n "${ENV_MOUNT_DIR}" ]] && rm -rf "${ENV_MOUNT_DIR}"; }
trap cleanup EXIT
if [[ -f "${ENV_FILE}" ]]; then
  # The container runs as appuser (uid 1000). A host .env with mode 600 owned by a
  # different uid is unreadable when bind-mounted directly, so python-dotenv raises
  # "PermissionError: [Errno 13] Permission denied: '/app/.env'" on import.
  # Mount a world-readable *copy* (in a private temp dir, removed on exit) instead of
  # loosening permissions on the real .env. --env-from-file still injects the vars.
  ENV_MOUNT_DIR="$(mktemp -d)"
  install -m 0644 "${ENV_FILE}" "${ENV_MOUNT_DIR}/.env"
  ENV_ARGS=(--env-from-file "${ENV_FILE}" -v "${ENV_MOUNT_DIR}/.env:/app/.env:ro")
fi

# Prefer the compose plugin (docker compose); fall back to legacy docker-compose.
if docker compose version >/dev/null 2>&1; then
  DC=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
  DC=(docker-compose)
else
  echo "docker compose (plugin) or docker-compose is required" >&2
  exit 1
fi

"${DC[@]}" run --rm \
  -p 8888:8888 \
  -v "${REPO_ROOT}/config:/app/config:ro" \
  -v "${REPO_ROOT}/WebScraping:/app/WebScraping" \
  -v "${REPO_ROOT}/Storage:/app/Storage" \
  -v "${REPO_ROOT}/BitsoApi:/app/BitsoApi" \
  -v "${REPO_ROOT}/src:/app/src" \
  -v "${REPO_ROOT}/notebooks:/app/notebooks" \
  -v "${REPO_ROOT}/logs:/app/logs" \
  -v "${REPO_ROOT}/data:/app/data" \
  -e PYTHONPATH=/app/src:/app/Storage:/app \
  "${ENV_ARGS[@]}" \
  scraper bash -c '
    cd /app &&
    # Pin tornado<6.5: Notebook 7.x FileFindHandler crashes on tornado 6.5+
    # (AttributeError: allowed_symlink_directory) → white screen / 500 on static JS.
    # ServerApp.base_url=/jupyter matches CloudFront path (IDE CFN).
    pip install --user notebook "openai>=1.0.0" "future>=0.18.3" "tornado<6.5" -q &&
    export PATH="$HOME/.local/bin:$PATH" &&
    python -m notebook \
      --ip=0.0.0.0 \
      --port=8888 \
      --no-browser \
      --allow-root \
      --notebook-dir=/app \
      --ServerApp.token="" \
      --ServerApp.password="" \
      --ServerApp.base_url="/jupyter/" \
      --ServerApp.allow_origin="*" \
      --ServerApp.allow_remote_access=True \
      --ServerApp.trust_xheaders=True \
      --ServerApp.disable_check_xsrf=True
  '
