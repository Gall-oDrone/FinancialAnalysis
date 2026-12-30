"""
Observability for the agentic (LLM) transforms.

* **MLflow Tracing** (default): when tracking is enabled, ``mlflow.openai.autolog()`` /
  ``mlflow.anthropic.autolog()`` record every LLM call (prompt, completion, latency, token
  usage) as a trace under the active run, visible in the MLflow UI "Traces" tab.
  Disable with ``MLFLOW_TRACING_ENABLED=false``.
* **AgentOps** (opt-in SaaS): initialised only when ``AGENTOPS_API_KEY`` is set. Prompts and
  completions are sent to AgentOps' hosted dashboard — keep this off for sensitive data.

``enable_llm_observability()`` is idempotent and never raises; it is called from
``agents.registry.get_llm_client`` so every client created through the registry is covered.
"""

from __future__ import annotations

import os
from typing import Dict

from core.logging import get_logger

logger = get_logger(__name__)

_state: Dict[str, bool] = {"mlflow": False, "agentops": False, "attempted": False}


def _flag(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def mlflow_tracing_enabled() -> bool:
    from ml.tracking import tracking_enabled

    return tracking_enabled() and _flag("MLFLOW_TRACING_ENABLED", True)


def agentops_enabled() -> bool:
    return bool(os.getenv("AGENTOPS_API_KEY", "").strip()) and _flag("AGENTOPS_ENABLED", True)


def enable_llm_observability() -> Dict[str, bool]:
    """Turn on whichever integrations are configured. Safe to call repeatedly."""
    if _state["attempted"]:
        return dict(_state)
    _state["attempted"] = True

    if mlflow_tracing_enabled():
        try:
            import mlflow

            mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
            for provider in ("openai", "anthropic"):
                try:
                    getattr(mlflow, provider).autolog()
                except Exception as exc:  # provider SDK not installed etc.
                    logger.debug("mlflow.%s.autolog unavailable: %s", provider, exc)
            _state["mlflow"] = True
            logger.info("MLflow tracing enabled for LLM calls")
        except Exception as exc:
            logger.warning("MLflow tracing could not be enabled: %s", exc)

    if agentops_enabled():
        try:
            import agentops

            agentops.init(
                api_key=os.environ["AGENTOPS_API_KEY"],
                default_tags=["financial-analysis", os.getenv("ENVIRONMENT", "development")],
                auto_start_session=True,
            )
            _state["agentops"] = True
            logger.info("AgentOps session started")
        except ImportError:
            logger.warning("AGENTOPS_API_KEY is set but the 'agentops' package is not installed")
        except Exception as exc:
            logger.warning("AgentOps could not be initialised: %s", exc)

    return dict(_state)


def end_llm_observability(success: bool = True) -> None:
    """Close the AgentOps session (MLflow traces end with their run)."""
    if not _state["agentops"]:
        return
    try:
        import agentops

        agentops.end_session("Success" if success else "Fail")
    except Exception as exc:  # pragma: no cover
        logger.debug("AgentOps end_session failed: %s", exc)
