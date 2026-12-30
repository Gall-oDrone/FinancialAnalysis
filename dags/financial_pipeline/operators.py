"""
Operator factory: run one step of the pipeline inside the project's container images.

``make_container_task`` returns either a :class:`KubernetesPodOperator` (EKS; the Airflow Helm
release launches pods in the ``financial-analysis-*`` namespace) or a :class:`DockerOperator`
(local docker-compose stack) with identical semantics:

* the image's own ENTRYPOINT is preserved (``/entrypoint.sh`` waits for Postgres in the scraper
  image, ``python -m pipelines.etl_cli`` in the ETL image) and ``arguments`` are appended to it;
* Postgres / AWS configuration is injected the same way the existing k8s CronJobs do it
  (ConfigMap ``financial-analysis-config`` + Secret ``financial-analysis-secrets``), or from the
  Airflow worker environment when running on Docker;
* scraper tasks get the extra kernel settings Chrome needs (2 GiB ``/dev/shm``, unconfined
  seccomp — mirrors ``k8s/base/scraper.yaml`` and ``docker-compose.yml``).

Jinja templating works for ``arguments`` and ``env`` (both are templated fields on the
underlying operators), so ``{{ data_interval_end | ds }}`` etc. can be used freely.
"""

from __future__ import annotations

import os
import re
from datetime import timedelta
from typing import Dict, List, Optional

from financial_pipeline.config import (
    DOCKER_PASSTHROUGH_ENV,
    PipelineSettings,
    load_settings,
)

ROLE_SCRAPER = "scraper"
ROLE_ETL = "etl"

# Container env var  <-  ConfigMap key   (same mapping as k8s/base/cronjobs-etl.yaml)
K8S_CONFIGMAP_ENV = {
    "PGDBHOST": "pg-host",
    "PGDBPORT": "pg-port",
    "PGDBNAME": "pg-dbname",
    "PGDBUSER": "pg-user",
}
K8S_SCRAPER_CONFIGMAP_ENV = {
    "SCRAPING_HEADLESS": "scraping-headless",
    "SCRAPING_TIMEOUT": "scraping-timeout",
    "SCRAPING_DEBUG": "scraping-debug",
    "CHROME_BIN": "chrome-bin",
    "CHROMEDRIVER_PATH": "chromedriver-path",
}
# Container env var  <-  Secret key  (optional=True: missing keys are tolerated, e.g. with IRSA)
K8S_SECRET_ENV = {
    "PGDBPASS": ("pg-password", False),
    "AWS_ACCESS_KEY_ID": ("aws-access-key-id", True),
    "AWS_SECRET_ACCESS_KEY": ("aws-secret-access-key", True),
    "OPENAI_API_KEY": ("openai-api-key", True),
    "ANTHROPIC_API_KEY": ("anthropic-api-key", True),
}

SCRAPER_SHM_BYTES = 2 * 1024 ** 3


def default_args(settings: Optional[PipelineSettings] = None) -> Dict:
    settings = settings or load_settings()
    args: Dict = {
        "owner": "financial-analysis",
        "depends_on_past": False,
        "retries": settings.retries,
        "retry_delay": timedelta(minutes=10),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(hours=1),
    }
    if settings.alert_emails:
        args.update({"email": list(settings.alert_emails), "email_on_failure": True})
    return args


def _dns_name(*parts: str) -> str:
    name = "-".join(parts).lower()
    name = re.sub(r"[^a-z0-9-]+", "-", name).strip("-")
    return name[:63].rstrip("-")


def make_container_task(
    task_id: str,
    *,
    role: str,
    arguments: List[str],
    env: Optional[Dict[str, str]] = None,
    settings: Optional[PipelineSettings] = None,
    execution_timeout: timedelta = timedelta(hours=2),
    cpu_request: str = "250m",
    memory_request: str = "512Mi",
    cpu_limit: str = "2",
    memory_limit: str = "3Gi",
    dag=None,
    **operator_kwargs,
):
    """
    Build the operator that runs ``arguments`` in the ``role`` image (``scraper`` or ``etl``).

    Extra ``operator_kwargs`` are passed straight to the concrete operator (e.g. ``doc_md``,
    ``pool``, ``trigger_rule``).
    """
    if role not in (ROLE_SCRAPER, ROLE_ETL):
        raise ValueError(f"role must be 'scraper' or 'etl', got {role!r}")

    settings = settings or load_settings()
    # Airflow identifiers -> MLflow run tags (see src/ml/tracking.py airflow_tags()).
    # Both operators template their env dicts, so Jinja is rendered at run time.
    airflow_env = {
        "FA_AIRFLOW_DAG_ID": "{{ dag.dag_id }}",
        "FA_AIRFLOW_RUN_ID": "{{ run_id }}",
        "FA_AIRFLOW_TASK_ID": "{{ task.task_id }}",
    }
    task_env: Dict[str, str] = {**settings.common_env(), **airflow_env, **(env or {})}
    image = settings.image_for(role)

    common = dict(
        task_id=task_id,
        execution_timeout=execution_timeout,
        dag=dag,
        **operator_kwargs,
    )

    if settings.is_kubernetes:
        return _kubernetes_task(
            common,
            settings=settings,
            role=role,
            image=image,
            arguments=arguments,
            env=task_env,
            cpu_request=cpu_request,
            memory_request=memory_request,
            cpu_limit=cpu_limit,
            memory_limit=memory_limit,
        )
    return _docker_task(
        common,
        settings=settings,
        role=role,
        image=image,
        arguments=arguments,
        env=task_env,
        memory_limit=memory_limit,
    )


# --------------------------------------------------------------------------------------------
# Kubernetes
# --------------------------------------------------------------------------------------------

def _kubernetes_task(
    common: Dict,
    *,
    settings: PipelineSettings,
    role: str,
    image: str,
    arguments: List[str],
    env: Dict[str, str],
    cpu_request: str,
    memory_request: str,
    cpu_limit: str,
    memory_limit: str,
):
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
    from kubernetes.client import models as k8s

    env_vars = [k8s.V1EnvVar(name=k, value=str(v)) for k, v in env.items()]

    configmap_env = dict(K8S_CONFIGMAP_ENV)
    if role == ROLE_SCRAPER:
        configmap_env.update(K8S_SCRAPER_CONFIGMAP_ENV)
    for env_name, key in configmap_env.items():
        env_vars.append(
            k8s.V1EnvVar(
                name=env_name,
                value_from=k8s.V1EnvVarSource(
                    config_map_key_ref=k8s.V1ConfigMapKeySelector(
                        name=settings.k8s_configmap, key=key
                    )
                ),
            )
        )
    for env_name, (key, optional) in K8S_SECRET_ENV.items():
        env_vars.append(
            k8s.V1EnvVar(
                name=env_name,
                value_from=k8s.V1EnvVarSource(
                    secret_key_ref=k8s.V1SecretKeySelector(
                        name=settings.k8s_secret, key=key, optional=optional
                    )
                ),
            )
        )

    volumes: List = []
    volume_mounts: List = []
    security_context = None
    if role == ROLE_SCRAPER:
        # Chrome needs a large /dev/shm and (per k8s/base/scraper.yaml) an unconfined seccomp profile.
        volumes.append(
            k8s.V1Volume(
                name="dshm",
                empty_dir=k8s.V1EmptyDirVolumeSource(medium="Memory", size_limit="2Gi"),
            )
        )
        volume_mounts.append(k8s.V1VolumeMount(name="dshm", mount_path="/dev/shm"))
        security_context = k8s.V1PodSecurityContext(
            seccomp_profile=k8s.V1SeccompProfile(type="Unconfined")
        )

    dag_id = getattr(common.get("dag"), "dag_id", "financial")
    return KubernetesPodOperator(
        name=_dns_name("fa", dag_id, common["task_id"]),
        namespace=settings.k8s_namespace,
        image=image,
        image_pull_policy=settings.k8s_image_pull_policy,
        arguments=arguments,  # keep the image ENTRYPOINT
        env_vars=env_vars,
        volumes=volumes,
        volume_mounts=volume_mounts,
        security_context=security_context,
        service_account_name=settings.k8s_service_account,
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": cpu_request, "memory": memory_request},
            limits={"cpu": cpu_limit, "memory": memory_limit},
        ),
        labels={"app": "financial-analysis", "component": role, "managed-by": "airflow"},
        in_cluster=settings.k8s_in_cluster,
        kubernetes_conn_id=settings.k8s_conn_id,
        get_logs=True,
        log_events_on_failure=True,
        on_finish_action="delete_pod",
        startup_timeout_seconds=600,
        **common,
    )


# --------------------------------------------------------------------------------------------
# Docker (local docker-compose stack)
# --------------------------------------------------------------------------------------------

def _docker_task(
    common: Dict,
    *,
    settings: PipelineSettings,
    role: str,
    image: str,
    arguments: List[str],
    env: Dict[str, str],
    memory_limit: str,
):
    from airflow.providers.docker.operators.docker import DockerOperator

    environment = {
        **env,
        "PGDBHOST": settings.docker_pg_host,
        "PGDBPORT": settings.docker_pg_port,
        "PGDBNAME": settings.docker_pg_dbname,
        "PGDBUSER": settings.docker_pg_user,
        "PGDBPASS": settings.docker_pg_password,
    }
    if role == ROLE_SCRAPER:
        environment.setdefault("SCRAPING_HEADLESS", "True")
        environment.setdefault("CHROME_BIN", "/usr/bin/google-chrome-stable")
        environment.setdefault("CHROMEDRIVER_PATH", "/usr/bin/chromedriver")
    for key in DOCKER_PASSTHROUGH_ENV:
        value = os.getenv(key)
        if value:
            environment.setdefault(key, value)

    kwargs = dict(
        image=image,
        command=arguments,  # appended to the image ENTRYPOINT, like `docker run IMAGE args...`
        environment=environment,
        docker_url=settings.docker_url,
        network_mode=settings.docker_network,
        api_version="auto",
        auto_remove="success",  # keep failed containers around for `docker logs`
        mount_tmp_dir=False,
        mem_limit=memory_limit.replace("Gi", "g").replace("Mi", "m"),
        tty=False,
    )
    if role == ROLE_SCRAPER:
        kwargs["shm_size"] = SCRAPER_SHM_BYTES
    return DockerOperator(**kwargs, **common)
