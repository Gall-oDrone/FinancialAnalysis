"""
Thin MLflow experiment-tracking wrapper for the ETL and evaluation code.

Design rules
------------
* **Opt-in**: tracking is active only when ``MLFLOW_TRACKING_URI`` is set (the compose ``etl``
  service and the Airflow tasks set it to ``http://mlflow:5000``). Without it every helper is a
  silent no-op, so notebooks/tests/CLI runs are unaffected. ``MLFLOW_TRACKING_DISABLED=true``
  forces the no-op mode even if a URI is present.
* **Never break the pipeline**: any MLflow error (server down, S3 artifact failure, ...) is
  logged as a warning and swallowed. A transform must not fail because tracking failed.
* **Airflow linkage**: when the task container receives ``FA_AIRFLOW_DAG_ID`` /
  ``FA_AIRFLOW_RUN_ID`` / ``FA_AIRFLOW_TASK_ID`` (set by dags/financial_pipeline/operators.py)
  they are attached as run tags so a DAG run can be found in the MLflow UI.

Usage
-----
    from ml.tracking import tracked_run

    with tracked_run("transform_news", experiment="etl-news", params={"since": since}) as run:
        df = ...
        run.log_metrics({"rows_out": len(df)})
        run.log_dataframe_sample(df, "sample.csv")
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, Mapping, Optional

import pandas as pd

from core.logging import get_logger

logger = get_logger(__name__)

DEFAULT_EXPERIMENT = "financial-analysis"
AIRFLOW_TAG_ENV = {
    "airflow.dag_id": "FA_AIRFLOW_DAG_ID",
    "airflow.run_id": "FA_AIRFLOW_RUN_ID",
    "airflow.task_id": "FA_AIRFLOW_TASK_ID",
}


def _flag(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def tracking_uri() -> Optional[str]:
    uri = os.getenv("MLFLOW_TRACKING_URI", "").strip()
    return uri or None


def tracking_enabled() -> bool:
    """True when runs should be recorded (URI configured and not explicitly disabled)."""
    if _flag("MLFLOW_TRACKING_DISABLED", False):
        return False
    return tracking_uri() is not None


def airflow_tags() -> Dict[str, str]:
    """Tags linking a run to the Airflow task that produced it (empty outside Airflow)."""
    tags = {}
    for tag, env_name in AIRFLOW_TAG_ENV.items():
        value = os.getenv(env_name, "").strip()
        if value:
            tags[tag] = value
    return tags


def _sanitize_params(params: Mapping[str, Any]) -> Dict[str, str]:
    """MLflow params are strings (max 6000 chars); drop None values."""
    out: Dict[str, str] = {}
    for key, value in params.items():
        if value is None:
            continue
        if isinstance(value, (list, tuple, set)):
            value = ",".join(str(v) for v in value)
        elif isinstance(value, (dict,)):
            value = json.dumps(value, default=str)
        out[str(key)] = str(value)[:6000]
    return out


def _sanitize_metrics(metrics: Mapping[str, Any]) -> Dict[str, float]:
    out: Dict[str, float] = {}
    for key, value in metrics.items():
        if value is None:
            continue
        try:
            fv = float(value)
        except (TypeError, ValueError):
            continue
        if fv != fv:  # NaN
            continue
        out[str(key)] = fv
    return out


class RunHandle:
    """Facade over an active MLflow run; every method is safe to call when tracking is off."""

    def __init__(self, mlflow_module=None, run=None):
        self._mlflow = mlflow_module
        self._run = run
        self._started = time.monotonic()

    # -- status ---------------------------------------------------------------------------
    @property
    def active(self) -> bool:
        return self._mlflow is not None and self._run is not None

    @property
    def run_id(self) -> Optional[str]:
        return self._run.info.run_id if self.active else None

    @property
    def elapsed_seconds(self) -> float:
        return time.monotonic() - self._started

    # -- logging --------------------------------------------------------------------------
    def _safe(self, method: str, *args, **kwargs) -> None:
        """Call ``mlflow.<method>(*args)`` only when a run is active; never raise."""
        if not self.active:
            return
        try:
            getattr(self._mlflow, method)(*args, **kwargs)
        except Exception as exc:  # pragma: no cover - depends on a live server
            logger.warning("MLflow %s failed (ignored): %s", method, exc)

    def log_params(self, params: Mapping[str, Any]) -> None:
        clean = _sanitize_params(params)
        if clean:
            self._safe("log_params", clean)

    def log_metrics(self, metrics: Mapping[str, Any], step: Optional[int] = None) -> None:
        clean = _sanitize_metrics(metrics)
        if clean:
            self._safe("log_metrics", clean, step=step)

    def set_tags(self, tags: Mapping[str, Any]) -> None:
        clean = {k: str(v) for k, v in tags.items() if v is not None}
        if clean:
            self._safe("set_tags", clean)

    def log_dict(self, payload: Dict[str, Any], artifact_file: str) -> None:
        self._safe("log_dict", payload, artifact_file)

    def log_text(self, text: str, artifact_file: str) -> None:
        self._safe("log_text", text, artifact_file)

    def log_artifact(self, local_path: str, artifact_path: Optional[str] = None) -> None:
        self._safe("log_artifact", local_path, artifact_path)

    def log_dataframe_sample(self, df: pd.DataFrame, artifact_file: str = "sample.csv", n: int = 50) -> None:
        """Log the first ``n`` rows as CSV plus the column schema (dtype per column)."""
        if not self.active or df is None:
            return
        try:
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / artifact_file
                df.head(n).to_csv(path, index=False)
                self._mlflow.log_artifact(str(path))
            self._mlflow.log_dict(
                {col: str(dtype) for col, dtype in df.dtypes.items()}, "schema.json"
            )
        except Exception as exc:  # pragma: no cover
            logger.warning("MLflow dataframe sample failed (ignored): %s", exc)

    def log_dataframe(self, df: pd.DataFrame, artifact_file: str) -> None:
        """Log a full DataFrame as CSV (use for small evaluation tables only)."""
        if not self.active or df is None:
            return
        try:
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / artifact_file
                df.to_csv(path, index=False)
                self._mlflow.log_artifact(str(path))
        except Exception as exc:  # pragma: no cover
            logger.warning("MLflow dataframe artifact failed (ignored): %s", exc)


@contextmanager
def tracked_run(
    run_name: str,
    *,
    experiment: str = DEFAULT_EXPERIMENT,
    params: Optional[Mapping[str, Any]] = None,
    tags: Optional[Mapping[str, Any]] = None,
    nested: Optional[bool] = None,
) -> Iterator[RunHandle]:
    """
    Context manager that opens an MLflow run (if tracking is enabled) and always yields a
    :class:`RunHandle`. ``duration_seconds`` and the final status are recorded automatically.
    Runs nest automatically when another run is active (e.g. ``transform_news`` calling
    ``ingest_news``).
    """
    if not tracking_enabled():
        yield RunHandle()
        return

    try:
        import mlflow
    except ImportError:
        logger.warning("MLFLOW_TRACKING_URI is set but mlflow is not installed; tracking disabled")
        yield RunHandle()
        return

    handle = RunHandle()
    try:
        mlflow.set_tracking_uri(tracking_uri())
        mlflow.set_experiment(experiment)
        if nested is None:
            nested = mlflow.active_run() is not None
        run = mlflow.start_run(run_name=run_name, nested=nested)
        handle = RunHandle(mlflow, run)
        all_tags = {**airflow_tags(), "fa.component": run_name, **(tags or {})}
        handle.set_tags(all_tags)
        if params:
            handle.log_params(params)
        logger.info("MLflow run started: %s (%s) experiment=%s", run_name, handle.run_id, experiment)
    except Exception as exc:
        logger.warning("MLflow run could not be started (tracking disabled for this call): %s", exc)
        yield RunHandle()
        return

    status = "FINISHED"
    try:
        yield handle
    except BaseException:
        status = "FAILED"
        raise
    finally:
        handle.log_metrics({"duration_seconds": handle.elapsed_seconds})
        try:
            mlflow.end_run(status=status)
        except Exception as exc:  # pragma: no cover
            logger.warning("MLflow end_run failed (ignored): %s", exc)


# ------------------------------------------------------------------------------------------
# DataFrame summaries shared by the ETL commands
# ------------------------------------------------------------------------------------------

def news_metrics(df: pd.DataFrame) -> Dict[str, float]:
    """Row counts, sentiment distribution and coverage metrics for a transformed news frame."""
    if df is None or df.empty:
        return {"rows": 0}
    n = len(df)
    metrics: Dict[str, float] = {"rows": n}
    if "sentiment_label" in df.columns:
        labels = df["sentiment_label"].astype(str).str.lower()
        for label in ("positive", "negative", "neutral"):
            metrics[f"sentiment_{label}_share"] = float((labels == label).mean())
    if "sentiment_score" in df.columns:
        scores = pd.to_numeric(df["sentiment_score"], errors="coerce")
        metrics["sentiment_score_mean"] = float(scores.mean())
        metrics["sentiment_score_std"] = float(scores.std(ddof=0))
    if "tickers" in df.columns:
        has_ticker = df["tickers"].apply(lambda v: bool(v) and v not in ("[]", "", None))
        metrics["ticker_coverage"] = float(has_ticker.mean())
    if "word_count" in df.columns:
        metrics["word_count_mean"] = float(pd.to_numeric(df["word_count"], errors="coerce").mean())
    if "content" in df.columns:
        metrics["content_null_share"] = float(df["content"].isna().mean())
    if "llm_error" in df.columns:
        metrics["llm_error_share"] = float(df["llm_error"].notna().mean())
    return metrics


def stocks_metrics(df: pd.DataFrame) -> Dict[str, float]:
    """Row counts, book coverage and indicator completeness for a transformed stocks frame."""
    if df is None or df.empty:
        return {"rows": 0}
    metrics: Dict[str, float] = {"rows": len(df)}
    if "book" in df.columns:
        metrics["books"] = float(df["book"].nunique())
    numeric = df.select_dtypes("number")
    if not numeric.empty:
        metrics["numeric_nan_share"] = float(numeric.isna().mean().mean())
    for col in ("rsi_14", "volatility_20d", "returns_1d", "sma_20"):
        if col in df.columns:
            metrics[f"{col}_nan_share"] = float(df[col].isna().mean())
    return metrics
