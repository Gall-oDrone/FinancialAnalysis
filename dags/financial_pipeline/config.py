"""
Runtime settings for the Financial Analysis DAGs.

Every setting is resolved in this order (first non-empty wins):

1. Plain environment variable, e.g. ``FA_RUNNER=docker`` (handy for tests / docker-compose).
2. Airflow Variable ``FA_RUNNER`` — which itself transparently reads ``AIRFLOW_VAR_FA_RUNNER``
   from the environment, then any configured secrets backend, then the metastore.
3. The default declared here.

Keep this module import-light: it is evaluated every time the scheduler parses the DAG files.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from typing import Dict, Optional

RUNNER_KUBERNETES = "kubernetes"
RUNNER_DOCKER = "docker"

# Images -------------------------------------------------------------------------------------
_ECR = "326105557351.dkr.ecr.us-east-1.amazonaws.com"
DEFAULT_IMAGES = {
    RUNNER_KUBERNETES: {
        "scraper": f"{_ECR}/financial-analysis-scraper:latest",
        "etl": f"{_ECR}/financial-analysis-etl:latest",
    },
    RUNNER_DOCKER: {
        # Built by `docker compose build scraper etl` (see docker-compose.yml `image:` keys).
        "scraper": "financial-analysis-scraper:latest",
        "etl": "financial-analysis-etl:latest",
    },
}

# Environment variables of the Airflow worker that are forwarded verbatim into task containers
# (DockerOperator only; on Kubernetes credentials come from the Secret / IRSA instead).
DOCKER_PASSTHROUGH_ENV = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "LLM_PROVIDER",
    "LLM_MODEL",
    "LLM_API_KEY_ENV_VAR",
    "LLM_ENABLE_AGENTIC_TRANSFORM",  # the name config.settings reads (was ENABLE_AGENTIC_TRANSFORM)
)


@lru_cache(maxsize=None)
def setting(key: str, default: Optional[str] = None) -> Optional[str]:
    """Resolve a ``FA_*`` setting (env var -> Airflow Variable -> default)."""
    value = os.getenv(key)
    if value is not None and value.strip() != "":
        return value.strip()
    try:  # pragma: no cover - requires an Airflow metastore / env
        from airflow.models import Variable

        value = Variable.get(key, default_var=None)
    except Exception:
        value = None
    if value is None or str(value).strip() == "":
        return default
    return str(value).strip()


def setting_bool(key: str, default: bool) -> bool:
    raw = setting(key, None)
    if raw is None:
        return default
    return raw.lower() in {"1", "true", "yes", "on"}


def setting_int(key: str, default: int) -> int:
    raw = setting(key, None)
    try:
        return int(raw) if raw is not None else default
    except ValueError:
        return default


@dataclass(frozen=True)
class PipelineSettings:
    """Snapshot of all settings used by the DAG files (resolved once per parse)."""

    runner: str
    scraper_image: str
    etl_image: str
    environment: str
    log_level: str
    # Kubernetes
    k8s_namespace: str
    k8s_service_account: Optional[str]
    k8s_configmap: str
    k8s_secret: str
    k8s_image_pull_policy: str
    k8s_in_cluster: bool
    k8s_conn_id: Optional[str]
    # Docker
    docker_url: str
    docker_network: str
    docker_pg_host: str
    docker_pg_port: str
    docker_pg_dbname: str
    docker_pg_user: str
    docker_pg_password: str
    # AWS / S3 (non-secret)
    aws_region: str
    aws_default_bucket: Optional[str]
    aws_news_bucket: Optional[str]
    aws_stocks_bucket: Optional[str]
    # MLOps
    mlflow_tracking_uri: Optional[str]
    trades_archive_bucket: Optional[str]
    sentiment_model: Optional[str]
    # LLM used by the agentic transform (non-secret part; API keys travel as secrets)
    llm_provider: Optional[str]
    llm_model: Optional[str]
    # Alerts
    alert_emails: tuple
    retries: int

    @property
    def is_kubernetes(self) -> bool:
        return self.runner == RUNNER_KUBERNETES

    def image_for(self, role: str) -> str:
        if role == "scraper":
            return self.scraper_image
        if role == "etl":
            return self.etl_image
        raise ValueError(f"Unknown image role: {role!r}")

    def common_env(self) -> Dict[str, str]:
        """Non-secret environment shared by every task container."""
        env = {
            "ENVIRONMENT": self.environment,
            "LOG_LEVEL": self.log_level,
            "AWS_DEFAULT_REGION": self.aws_region,
            "PYTHONUNBUFFERED": "1",
        }
        if self.aws_default_bucket:
            env["AWS_DEFAULT_BUCKET"] = self.aws_default_bucket
        if self.aws_news_bucket:
            env["AWS_NEWS_BUCKET"] = self.aws_news_bucket
        if self.aws_stocks_bucket:
            env["AWS_DEFAULT_STOCKS_BUCKET"] = self.aws_stocks_bucket
        if self.mlflow_tracking_uri:
            env["MLFLOW_TRACKING_URI"] = self.mlflow_tracking_uri
        if self.trades_archive_bucket:
            env["TRADES_ARCHIVE_BUCKET"] = self.trades_archive_bucket
        if self.sentiment_model:
            env["ML_SENTIMENT_MODEL_PATH"] = self.sentiment_model
        return env

    def llm_env(self) -> Dict[str, str]:
        """Non-secret LLM settings for the agentic transform task.

        API keys are not here: on Kubernetes they come from the Secret (operators.K8S_SECRET_ENV),
        on Docker from the worker environment (DOCKER_PASSTHROUGH_ENV).
        """
        env: Dict[str, str] = {}
        if self.llm_provider:
            env["LLM_PROVIDER"] = self.llm_provider
        if self.llm_model:
            env["LLM_MODEL"] = self.llm_model
        return env


def load_settings() -> PipelineSettings:
    runner = (setting("FA_RUNNER", RUNNER_KUBERNETES) or RUNNER_KUBERNETES).lower()
    if runner not in DEFAULT_IMAGES:
        raise ValueError(f"FA_RUNNER must be one of {sorted(DEFAULT_IMAGES)}, got {runner!r}")

    images = DEFAULT_IMAGES[runner]
    alert_emails = tuple(
        e.strip() for e in (setting("FA_ALERT_EMAILS", "") or "").split(",") if e.strip()
    )
    return PipelineSettings(
        runner=runner,
        scraper_image=setting("FA_SCRAPER_IMAGE", images["scraper"]),
        etl_image=setting("FA_ETL_IMAGE", images["etl"]),
        environment=setting("FA_ENVIRONMENT", "development"),
        log_level=setting("FA_LOG_LEVEL", "INFO"),
        k8s_namespace=setting("FA_K8S_NAMESPACE", "financial-analysis-dev"),
        k8s_service_account=setting("FA_K8S_SERVICE_ACCOUNT", None),
        k8s_configmap=setting("FA_K8S_CONFIGMAP", "financial-analysis-config"),
        k8s_secret=setting("FA_K8S_SECRET", "financial-analysis-secrets"),
        k8s_image_pull_policy=setting("FA_K8S_IMAGE_PULL_POLICY", "Always"),
        k8s_in_cluster=setting_bool("FA_K8S_IN_CLUSTER", True),
        k8s_conn_id=setting("FA_K8S_CONN_ID", None),
        docker_url=setting("FA_DOCKER_URL", "unix://var/run/docker.sock"),
        docker_network=setting("FA_DOCKER_NETWORK", "financial_network"),
        docker_pg_host=setting("FA_PG_HOST", "postgres"),
        docker_pg_port=setting("FA_PG_PORT", "5432"),
        docker_pg_dbname=setting("FA_PG_DBNAME", "financial_db"),
        docker_pg_user=setting("FA_PG_USER", "financial_user"),
        docker_pg_password=setting("FA_PG_PASSWORD", os.getenv("POSTGRES_PASSWORD", "financial_pass_123")),
        aws_region=setting("FA_AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1")),
        aws_default_bucket=setting("FA_AWS_DEFAULT_BUCKET", os.getenv("AWS_DEFAULT_BUCKET")),
        aws_news_bucket=setting("FA_AWS_NEWS_BUCKET", os.getenv("AWS_NEWS_BUCKET")),
        aws_stocks_bucket=setting(
            "FA_AWS_STOCKS_BUCKET",
            os.getenv("AWS_DEFAULT_STOCKS_BUCKET") or os.getenv("AWS_STOCKS_BUCKET"),
        ),
        mlflow_tracking_uri=setting("FA_MLFLOW_TRACKING_URI", os.getenv("MLFLOW_TRACKING_URI")),
        trades_archive_bucket=setting("FA_TRADES_ARCHIVE_BUCKET", os.getenv("TRADES_ARCHIVE_BUCKET")),
        sentiment_model=setting("FA_SENTIMENT_MODEL", os.getenv("ML_SENTIMENT_MODEL_PATH")),
        llm_provider=setting("FA_LLM_PROVIDER", os.getenv("LLM_PROVIDER")),
        llm_model=setting("FA_LLM_MODEL", os.getenv("LLM_MODEL")),
        alert_emails=alert_emails,
        retries=setting_int("FA_TASK_RETRIES", 1),
    )
