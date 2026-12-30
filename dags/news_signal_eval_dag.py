"""
news_signal_eval — does our news sentiment predict BTC moves? (daily, MLflow-tracked)

    evaluate_news_signal   (etl img: evaluate-news-signal --since S --until U --backends ...)

For the news published in ``[U - FA_EVAL_LOOKBACK_DAYS, U]`` (``U`` = two days before the
run date, so 24h forward returns are settled) the task re-scores every article with each
configured sentiment backend and joins it with BTC forward returns read from the trading-bot
Parquet archive (``s3://FA_TRADES_ARCHIVE_BUCKET/trades_compacted/book=btc_usd``).

One MLflow run per backend lands in experiment ``news-signal-eval`` with Spearman IC, hit rate,
mean return per sentiment bucket and coverage per horizon, plus the per-article table.

The ``llm`` backend scores what the agentic transform stored (``llm_overall_sentiment`` in
Postgres ``financial_news_transformed``); it calls no LLM. Without stored scores for the
window its run only records ``llm_scored = 0``.

Settings (Airflow Variables or env, see dags/financial_pipeline/config.py):
  FA_RUNNER, FA_MLFLOW_TRACKING_URI, FA_TRADES_ARCHIVE_BUCKET (required),
  FA_EVAL_SCHEDULE, FA_EVAL_BACKENDS, FA_EVAL_BOOK, FA_EVAL_HORIZONS, FA_EVAL_LOOKBACK_DAYS
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG

from financial_pipeline.config import load_settings, setting, setting_int
from financial_pipeline.operators import ROLE_ETL, default_args, make_container_task

settings = load_settings()

SCHEDULE = setting("FA_EVAL_SCHEDULE", "0 3 * * *")
BACKENDS = setting("FA_EVAL_BACKENDS", "vader,transformers,llm")
BOOK = setting("FA_EVAL_BOOK", "btc_usd")
HORIZONS = setting("FA_EVAL_HORIZONS", "1h,4h,24h")
LOOKBACK_DAYS = setting_int("FA_EVAL_LOOKBACK_DAYS", 7)

# Evaluate a settled window: end two days before the logical date so 24h exits exist.
UNTIL = "{{ macros.ds_add(ds, -2) }}"
SINCE = "{{ macros.ds_add(ds, -%d) }}" % (2 + LOOKBACK_DAYS)

with DAG(
    dag_id="news_signal_eval",
    description="Evaluate news sentiment backends against BTC forward returns (MLflow experiment news-signal-eval)",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args=default_args(settings),
    tags=["financial-analysis", "mlops", "news", settings.runner],
    doc_md=__doc__,
) as dag:

    evaluate_news_signal = make_container_task(
        "evaluate_news_signal",
        role=ROLE_ETL,
        arguments=[
            "evaluate-news-signal",
            "--since", SINCE,
            "--until", UNTIL,
            "--backends", BACKENDS,
            "--book", BOOK,
            "--horizons", HORIZONS,
        ],
        settings=settings,
        execution_timeout=timedelta(hours=2),
        cpu_request="1",
        memory_request="2Gi",
        memory_limit="6Gi",  # transformer backends load FinBERT on CPU
        doc_md="Scores each backend over the window and logs IC / hit-rate metrics to MLflow.",
    )
