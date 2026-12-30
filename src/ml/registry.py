"""
Hugging Face models in the MLflow Model Registry.

Two responsibilities:

1. **Register** a public Hugging Face text-classification model (FinBERT & friends) as a
   versioned MLflow model, optionally with an alias such as ``champion``::

       python -m pipelines.etl_cli register-model --hf-id ProsusAI/finbert \\
           --name news-sentiment --alias champion

2. **Load** a text-classification pipeline from *either* a registry/run URI or a plain
   Hugging Face id, so the ETL can switch between them with one setting
   (``ML_SENTIMENT_MODEL_PATH``)::

       models:/news-sentiment@champion     -> MLflow registry (alias)
       models:/news-sentiment/3            -> MLflow registry (version)
       runs:/<run_id>/model                -> a specific run
       ProsusAI/finbert                    -> Hugging Face Hub (cached locally)

Public models need no Hugging Face token. Set ``HF_TOKEN`` only for gated repositories.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any, Dict, Optional

from core.logging import get_logger

logger = get_logger(__name__)

DEFAULT_SENTIMENT_MODEL_ID = "ProsusAI/finbert"
DEFAULT_SENTIMENT_REGISTRY_NAME = "news-sentiment"
DEFAULT_INTENT_MODEL_ID = "facebook/bart-large-mnli"

# Public, CPU-friendly candidates for the news-sentiment comparison (see docs/mlops.md).
SENTIMENT_MODEL_CANDIDATES = {
    "finbert": "ProsusAI/finbert",
    "finbert-tone": "yiyanghkust/finbert-tone",
    "twitter-roberta": "cardiffnlp/twitter-roberta-base-sentiment-latest",
}

MLFLOW_URI_PREFIXES = ("models:/", "runs:/", "mlflow-artifacts:/")


def is_mlflow_model_uri(uri: Optional[str]) -> bool:
    return bool(uri) and str(uri).startswith(MLFLOW_URI_PREFIXES)


def resolve_sentiment_model(explicit: Optional[str] = None) -> str:
    """
    Decide which sentiment model the ``transformers`` backend should load.

    Precedence: explicit argument -> ``ML_SENTIMENT_MODEL_PATH`` env/setting -> FinBERT.
    Short aliases from :data:`SENTIMENT_MODEL_CANDIDATES` are accepted (``finbert-tone``).
    """
    value = (explicit or os.getenv("ML_SENTIMENT_MODEL_PATH") or "").strip()
    if not value:
        return DEFAULT_SENTIMENT_MODEL_ID
    return SENTIMENT_MODEL_CANDIDATES.get(value, value)


def load_text_classification_pipeline(model_uri: str, *, task: str = "text-classification", **pipeline_kwargs):
    """
    Return a ``transformers`` pipeline for ``model_uri`` (registry URI or Hugging Face id).

    ``pipeline_kwargs`` (e.g. ``truncation=True, max_length=512``) are applied in both cases.
    """
    if is_mlflow_model_uri(model_uri):
        import mlflow
        import mlflow.transformers

        uri = os.getenv("MLFLOW_TRACKING_URI")
        if uri:
            mlflow.set_tracking_uri(uri)
        logger.info("Loading %s pipeline from MLflow: %s", task, model_uri)
        pipe = mlflow.transformers.load_model(model_uri, return_type="pipeline")
        # mlflow returns a ready pipeline; apply runtime kwargs on call via _preprocess_params
        for key, value in pipeline_kwargs.items():
            try:
                pipe._preprocess_params[key] = value  # type: ignore[attr-defined]
            except Exception:
                pass
        return pipe

    from transformers import pipeline

    logger.info("Loading %s pipeline from Hugging Face Hub: %s", task, model_uri)
    token = os.getenv("HF_TOKEN") or None
    return pipeline(task, model=model_uri, token=token, **pipeline_kwargs)


@dataclass
class RegisteredModelInfo:
    name: str
    version: str
    run_id: str
    model_uri: str
    alias: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "version": self.version,
            "run_id": self.run_id,
            "model_uri": self.model_uri,
            "alias": self.alias,
        }


def _pinned_requirements(*packages: str) -> list:
    """``pkg==<installed version>`` for the packages that are importable (others skipped)."""
    from importlib import metadata

    reqs = []
    for pkg in packages:
        try:
            reqs.append(f"{pkg}=={metadata.version(pkg)}")
        except metadata.PackageNotFoundError:
            continue
    return reqs


def register_hf_text_classifier(
    hf_model_id: str,
    *,
    name: str = DEFAULT_SENTIMENT_REGISTRY_NAME,
    alias: Optional[str] = None,
    task: str = "text-classification",
    experiment: str = "model-registry",
    description: Optional[str] = None,
    extra_tags: Optional[Dict[str, str]] = None,
) -> RegisteredModelInfo:
    """
    Download ``hf_model_id`` from the Hub, log it with ``mlflow.transformers`` and register it
    under ``name``. Requires ``MLFLOW_TRACKING_URI``.

    Returns the registered version; when ``alias`` is given (e.g. ``champion``) it is moved to
    the new version so ``models:/<name>@<alias>`` resolves to it.
    """
    if not os.getenv("MLFLOW_TRACKING_URI"):
        raise RuntimeError("MLFLOW_TRACKING_URI must be set to register models")

    import mlflow
    import mlflow.transformers
    from mlflow import MlflowClient
    from transformers import pipeline

    hf_model_id = SENTIMENT_MODEL_CANDIDATES.get(hf_model_id, hf_model_id)
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    mlflow.set_experiment(experiment)

    token = os.getenv("HF_TOKEN") or None
    logger.info("Downloading %s (%s) from Hugging Face Hub...", hf_model_id, task)
    pipe = pipeline(task, model=hf_model_id, token=token, truncation=True, max_length=512)

    labels = []
    try:
        labels = list(pipe.model.config.id2label.values())
    except Exception:
        pass

    run_name = f"register-{hf_model_id.replace('/', '-')}"
    with mlflow.start_run(run_name=run_name) as run:
        mlflow.set_tags(
            {
                "fa.component": "register_model",
                "hf.model_id": hf_model_id,
                "hf.task": task,
                **(extra_tags or {}),
            }
        )
        mlflow.log_params(
            {
                "hf_model_id": hf_model_id,
                "task": task,
                "labels": ",".join(str(l) for l in labels),
                "architecture": type(pipe.model).__name__,
            }
        )
        example = "Bitcoin rallies after the ETF approval; analysts raise targets."
        info = mlflow.transformers.log_model(
            transformers_model=pipe,
            name="model",
            task=task,
            registered_model_name=name,
            input_example=example,
            metadata={"hf_model_id": hf_model_id, "labels": labels},
            # Explicit requirements: MLflow's inference would otherwise import torchvision
            # (not installed, not needed for text classification).
            pip_requirements=_pinned_requirements("transformers", "torch", "tokenizers", "numpy"),
        )
        run_id = run.info.run_id

    client = MlflowClient()
    versions = client.search_model_versions(f"name='{name}' and run_id='{run_id}'")
    if not versions:
        raise RuntimeError(f"Model {name} was logged but no version is linked to run {run_id}")
    version = str(max(int(v.version) for v in versions))

    if description:
        client.update_model_version(name=name, version=version, description=description)
    client.set_model_version_tag(name, version, "hf_model_id", hf_model_id)
    if alias:
        client.set_registered_model_alias(name, alias, version)
        logger.info("Alias %s -> %s v%s", alias, name, version)

    model_uri = f"models:/{name}@{alias}" if alias else f"models:/{name}/{version}"
    logger.info("Registered %s as %s (version %s, run %s)", hf_model_id, model_uri, version, run_id)
    return RegisteredModelInfo(name=name, version=version, run_id=run_id, model_uri=model_uri, alias=alias)
