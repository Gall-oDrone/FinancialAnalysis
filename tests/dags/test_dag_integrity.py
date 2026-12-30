"""
DAG integrity tests for dags/.

They load the DAG files exactly like the scheduler does (``DagBag``) for both runners and
assert the task graph. Airflow is a heavy optional dependency, so the whole module is skipped
when it is not installed; the docker-compose ``airflow`` profile image has everything needed:

    docker compose --profile airflow run --rm -v "$PWD/tests:/opt/airflow/tests:ro" \
        airflow-scheduler bash -c "cd /opt/airflow && python -m pytest tests/dags -q"
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = REPO_ROOT / "dags"

EXPECTED_NEWS_TASKS = {"scrape_news", "export_raw_news_to_s3", "transform_news", "export_genai_news"}
EXPECTED_STOCKS_TASKS = {"scrape_stocks", "export_raw_stocks_to_s3", "transform_stocks"}


def _load_dagbag(monkeypatch, runner: str) -> DagBag:
    """Parse the DAG folder with a given FA_RUNNER (fresh import each time)."""
    monkeypatch.setenv("FA_RUNNER", runner)
    monkeypatch.setenv("FA_AWS_DEFAULT_BUCKET", "unit-test-bucket")
    monkeypatch.setenv("FA_MLFLOW_TRACKING_URI", "http://mlflow:5000")
    monkeypatch.setenv("FA_TRADES_ARCHIVE_BUCKET", "unit-test-archive")
    # Settings are cached per process; drop cached modules so each runner re-evaluates them.
    for mod in list(sys.modules):
        if mod == "financial_pipeline" or mod.startswith("financial_pipeline."):
            sys.modules.pop(mod)
    if str(DAGS_DIR) not in sys.path:
        sys.path.insert(0, str(DAGS_DIR))
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


@pytest.fixture(params=["docker", "kubernetes"])
def dagbag(request, monkeypatch) -> DagBag:
    provider = {
        "docker": "airflow.providers.docker.operators.docker",
        "kubernetes": "airflow.providers.cncf.kubernetes.operators.pod",
    }[request.param]
    pytest.importorskip(provider)
    return _load_dagbag(monkeypatch, request.param)


def test_no_import_errors(dagbag: DagBag):
    assert dagbag.import_errors == {}, dagbag.import_errors


def test_expected_dags_present(dagbag: DagBag):
    assert {"news_pipeline", "stocks_pipeline", "news_signal_eval"} <= set(dagbag.dag_ids)


def test_news_signal_eval_graph(dagbag: DagBag):
    dag = dagbag.get_dag("news_signal_eval")
    assert set(dag.task_ids) == {"evaluate_news_signal"}
    task = dag.get_task("evaluate_news_signal")
    args = getattr(task, "arguments", None) or getattr(task, "command", None)
    assert args[0] == "evaluate-news-signal"
    assert "--backends" in args and "--horizons" in args


def test_mlflow_and_airflow_env_are_passed(dagbag: DagBag):
    """Task containers get MLFLOW_TRACKING_URI and FA_AIRFLOW_* (for MLflow run tags)."""
    dag = dagbag.get_dag("news_pipeline")
    task = dag.get_task("transform_news")
    if hasattr(task, "environment"):  # DockerOperator
        env = task.environment
    else:  # KubernetesPodOperator
        env = {e.name: e.value for e in task.env_vars if e.value is not None}
    assert env["MLFLOW_TRACKING_URI"] == os.environ["FA_MLFLOW_TRACKING_URI"]
    assert env["FA_AIRFLOW_DAG_ID"] == "{{ dag.dag_id }}"
    assert env["FA_AIRFLOW_TASK_ID"] == "{{ task.task_id }}"


def test_news_pipeline_graph(dagbag: DagBag):
    dag = dagbag.get_dag("news_pipeline")
    assert set(dag.task_ids) == EXPECTED_NEWS_TASKS
    assert dag.get_task("scrape_news").downstream_task_ids == {"export_raw_news_to_s3"}
    assert dag.get_task("export_raw_news_to_s3").downstream_task_ids == {"transform_news"}
    assert dag.get_task("transform_news").downstream_task_ids == {"export_genai_news"}
    assert dag.catchup is False
    assert dag.max_active_runs == 1


def test_stocks_pipeline_graph(dagbag: DagBag):
    dag = dagbag.get_dag("stocks_pipeline")
    assert set(dag.task_ids) == EXPECTED_STOCKS_TASKS
    assert dag.get_task("scrape_stocks").downstream_task_ids == {"export_raw_stocks_to_s3"}
    assert dag.get_task("export_raw_stocks_to_s3").downstream_task_ids == {"transform_stocks"}


def test_tasks_keep_image_entrypoint_and_pass_window(dagbag: DagBag):
    """ETL tasks must pass --since/--until templates and never override the image ENTRYPOINT."""
    dag = dagbag.get_dag("news_pipeline")
    task = dag.get_task("transform_news")
    args = getattr(task, "arguments", None) or getattr(task, "command", None)
    assert args[0] == "transform-news"
    assert "--upload-s3" in args
    assert any("data_interval_end" in a for a in args)
    if hasattr(task, "cmds"):  # KubernetesPodOperator
        assert not task.cmds
        assert task.namespace == os.getenv("FA_K8S_NAMESPACE", "financial-analysis-dev")


def test_scraper_task_runs_notebook_runner(dagbag: DagBag):
    dag = dagbag.get_dag("stocks_pipeline")
    task = dag.get_task("scrape_stocks")
    args = getattr(task, "arguments", None) or getattr(task, "command", None)
    assert args == ["python", "WebScraping/run_stock_collector.py"]
