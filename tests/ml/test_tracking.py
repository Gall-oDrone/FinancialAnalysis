"""ml.tracking must be a silent no-op without MLFLOW_TRACKING_URI and must never raise."""

import os
import sys
from pathlib import Path

import pandas as pd
import pytest

SRC = Path(__file__).resolve().parents[2] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ml import tracking  # noqa: E402


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for key in ("MLFLOW_TRACKING_URI", "MLFLOW_TRACKING_DISABLED", "FA_AIRFLOW_DAG_ID",
                "FA_AIRFLOW_RUN_ID", "FA_AIRFLOW_TASK_ID"):
        monkeypatch.delenv(key, raising=False)


def test_disabled_without_uri():
    assert tracking.tracking_enabled() is False
    with tracking.tracked_run("unit", params={"a": 1}) as run:
        assert run.active is False
        assert run.run_id is None
        # every helper is a no-op
        run.log_params({"x": 1})
        run.log_metrics({"m": 1.0})
        run.set_tags({"t": "v"})
        run.log_dataframe_sample(pd.DataFrame({"a": [1]}))


def test_disabled_flag_overrides_uri(monkeypatch):
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://example.invalid:5000")
    monkeypatch.setenv("MLFLOW_TRACKING_DISABLED", "true")
    assert tracking.tracking_enabled() is False


def test_airflow_tags(monkeypatch):
    monkeypatch.setenv("FA_AIRFLOW_DAG_ID", "news_pipeline")
    monkeypatch.setenv("FA_AIRFLOW_RUN_ID", "manual__2026-01-01")
    assert tracking.airflow_tags() == {
        "airflow.dag_id": "news_pipeline",
        "airflow.run_id": "manual__2026-01-01",
    }


def test_sanitizers_drop_none_and_nan():
    assert tracking._sanitize_params({"a": None, "b": [1, 2], "c": {"k": 1}}) == {"b": "1,2", "c": '{"k": 1}'}
    assert tracking._sanitize_metrics({"a": None, "b": "x", "c": float("nan"), "d": "2"}) == {"d": 2.0}


def test_news_metrics_summary():
    df = pd.DataFrame(
        {
            "sentiment_label": ["positive", "negative", "neutral", "positive"],
            "sentiment_score": [0.5, -0.4, 0.0, 0.8],
            "tickers": [["BTC"], [], "[]", ["ETH"]],
            "word_count": [100, 200, 300, 400],
            "content": ["a", None, "c", "d"],
        }
    )
    m = tracking.news_metrics(df)
    assert m["rows"] == 4
    assert m["sentiment_positive_share"] == pytest.approx(0.5)
    assert m["ticker_coverage"] == pytest.approx(0.5)
    assert m["content_null_share"] == pytest.approx(0.25)
    assert tracking.news_metrics(pd.DataFrame()) == {"rows": 0}


def _sqlite_store(tmp_path, monkeypatch, experiment: str = "unit-test") -> str:
    """Point MLflow at a throwaway SQLite store with artifacts under tmp_path."""
    mlflow = pytest.importorskip("mlflow")
    uri = f"sqlite:///{tmp_path}/mlflow.db"
    monkeypatch.setenv("MLFLOW_TRACKING_URI", uri)
    client = mlflow.MlflowClient(tracking_uri=uri)
    client.create_experiment(experiment, artifact_location=f"file://{tmp_path}/artifacts")
    return uri


def test_tracked_run_with_sqlite_store(tmp_path, monkeypatch):
    """With a real store the wrapper records params/metrics/tags/artifacts and nests runs."""
    mlflow = pytest.importorskip("mlflow")
    uri = _sqlite_store(tmp_path, monkeypatch)
    monkeypatch.setenv("FA_AIRFLOW_DAG_ID", "news_pipeline")

    with tracking.tracked_run("outer", experiment="unit-test", params={"since": "2026-01-01"}) as outer:
        assert outer.active
        outer.log_metrics({"rows": 3})
        outer.log_dataframe_sample(pd.DataFrame({"a": [1, 2, 3]}), "sample.csv")
        with tracking.tracked_run("inner", experiment="unit-test") as inner:
            assert inner.active and inner.run_id != outer.run_id
        outer_id = outer.run_id

    client = mlflow.MlflowClient(tracking_uri=uri)
    run = client.get_run(outer_id)
    assert run.data.params["since"] == "2026-01-01"
    assert run.data.metrics["rows"] == 3
    assert "duration_seconds" in run.data.metrics
    assert run.data.tags["airflow.dag_id"] == "news_pipeline"
    assert run.data.tags["fa.component"] == "outer"
    assert run.info.status == "FINISHED"
    artifacts = {a.path for a in client.list_artifacts(outer_id)}
    assert {"sample.csv", "schema.json"} <= artifacts
    # the nested run is attached to the outer run
    inner_runs = client.search_runs(
        [run.info.experiment_id], f"tags.mlflow.parentRunId = '{outer_id}'"
    )
    assert len(inner_runs) == 1


def test_tracked_run_marks_failed_on_exception(tmp_path, monkeypatch):
    mlflow = pytest.importorskip("mlflow")
    uri = _sqlite_store(tmp_path, monkeypatch)
    with pytest.raises(RuntimeError):
        with tracking.tracked_run("boom", experiment="unit-test") as run:
            run_id = run.run_id
            raise RuntimeError("x")
    client = mlflow.MlflowClient(tracking_uri=uri)
    assert client.get_run(run_id).info.status == "FAILED"
