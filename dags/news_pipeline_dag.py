"""
news_pipeline — Yahoo Finance news: scrape -> raw to S3 -> NLP transform -> GenAI JSONL export.

    scrape_news ──> export_raw_news_to_s3 ──> transform_news ──> export_genai_news
    (scraper img)   (etl img: ingest-news)    (etl img:          (etl img: export-genai
                           │                   transform-news)    --upload-s3)
                           └──> agentic_transform_news    (opt-in: FA_NEWS_ENABLE_AGENTIC=true)
                                (etl img: transform-news-agentic --upload-s3)

* ``scrape_news`` executes ``WebScraping/notebooks/NewsCollector-Staging.ipynb`` headlessly
  (``WebScraping/run_news_collector.py``) and writes articles to Postgres ``financial_news``.
* The ETL steps read that table for the run window ``[since, until]`` (``FA_NEWS_LOOKBACK_DAYS``
  days ending at ``data_interval_end``) and upload CSV/JSONL to S3 via ``pipelines.etl_cli``.
* ``agentic_transform_news`` sends the articles of the window that have no LLM enrichment yet
  to the LLM (``FinancialMetricsTask``), at most ``FA_NEWS_AGENTIC_MAX_ROWS`` per run, and
  stores the result in Postgres ``financial_news_transformed`` and under ``agentic=true/`` in
  S3. It costs LLM calls, so it only exists when ``FA_NEWS_ENABLE_AGENTIC`` is true.

Settings (Airflow Variables or env, see dags/financial_pipeline/config.py):
  FA_RUNNER, FA_NEWS_SCHEDULE, FA_NEWS_TOPICS, FA_NEWS_LOOKBACK_DAYS, FA_NEWS_SENTIMENT_BACKEND,
  FA_NEWS_ENABLE_GENAI_EXPORT, FA_NEWS_ENABLE_AGENTIC, FA_NEWS_AGENTIC_MAX_ROWS, FA_LLM_PROVIDER,
  FA_LLM_MODEL, FA_AWS_DEFAULT_BUCKET / FA_AWS_NEWS_BUCKET, ...
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG

from financial_pipeline.config import load_settings, setting, setting_bool, setting_int
from financial_pipeline.operators import ROLE_ETL, ROLE_SCRAPER, default_args, make_container_task

settings = load_settings()

SCHEDULE = setting("FA_NEWS_SCHEDULE", "0 */6 * * *")
TOPICS = setting("FA_NEWS_TOPICS", "crypto")
LOOKBACK_DAYS = setting_int("FA_NEWS_LOOKBACK_DAYS", 1)
SENTIMENT_BACKEND = setting("FA_NEWS_SENTIMENT_BACKEND", "vader")
ENABLE_GENAI_EXPORT = setting_bool("FA_NEWS_ENABLE_GENAI_EXPORT", True)
ENABLE_AGENTIC = setting_bool("FA_NEWS_ENABLE_AGENTIC", False)  # LLM calls cost money: opt-in
AGENTIC_MAX_ROWS = setting_int("FA_NEWS_AGENTIC_MAX_ROWS", 200)  # LLM calls per run (0 = no cap)

# Run window: articles published in the last LOOKBACK_DAYS days up to the end of the interval.
UNTIL = "{{ data_interval_end | ds }}"
SINCE = "{{ macros.ds_add(data_interval_end | ds, -%d) }}" % LOOKBACK_DAYS

with DAG(
    dag_id="news_pipeline",
    description="Scrape Yahoo Finance news, land raw data in S3, run NLP transforms, export GenAI JSONL",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=6),
    default_args=default_args(settings),
    tags=["financial-analysis", "news", settings.runner],
    doc_md=__doc__,
) as dag:

    scrape_news = make_container_task(
        "scrape_news",
        role=ROLE_SCRAPER,
        arguments=["python", "WebScraping/run_news_collector.py"],
        env={
            "NEWS_SCRAPE_TOPICS": TOPICS,
            "NOTEBOOK_TIMEOUT_SECONDS": str(3 * 60 * 60),
        },
        settings=settings,
        execution_timeout=timedelta(hours=3, minutes=30),
        cpu_request="500m",
        memory_request="1Gi",
        memory_limit="3Gi",
        doc_md="Runs NewsCollector-Staging.ipynb headlessly (Selenium + Chrome) and stores articles in Postgres.",
    )

    export_raw_news_to_s3 = make_container_task(
        "export_raw_news_to_s3",
        role=ROLE_ETL,
        arguments=["ingest-news", "--since", SINCE, "--until", UNTIL, "--upload-s3"],
        settings=settings,
        execution_timeout=timedelta(minutes=30),
        memory_limit="2Gi",
        doc_md="Reads the scraped window from Postgres and uploads the raw CSV to `s3://<bucket>/raw/news/`.",
    )

    transform_news = make_container_task(
        "transform_news",
        role=ROLE_ETL,
        arguments=[
            "transform-news",
            "--since", SINCE,
            "--until", UNTIL,
            "--sentiment", SENTIMENT_BACKEND,
            "--upload-s3",
        ],
        settings=settings,
        execution_timeout=timedelta(hours=1),
        memory_request="1Gi",
        memory_limit="4Gi",
        doc_md="NLP enrichment (sentiment, intent, keywords, tickers) -> `s3://<bucket>/transformed/news/`.",
    )

    scrape_news >> export_raw_news_to_s3 >> transform_news

    if ENABLE_GENAI_EXPORT:
        export_genai_news = make_container_task(
            "export_genai_news",
            role=ROLE_ETL,
            arguments=["export-genai", "--since", SINCE, "--until", UNTIL, "--upload-s3"],
            settings=settings,
            execution_timeout=timedelta(hours=1),
            memory_request="1Gi",
            memory_limit="4Gi",
            doc_md="JSONL export for RAG/GenAI -> `s3://<bucket>/genai/news/year=/month=/day=/`.",
        )
        transform_news >> export_genai_news

    if ENABLE_AGENTIC:
        agentic_transform_news = make_container_task(
            "agentic_transform_news",
            role=ROLE_ETL,
            arguments=[
                "transform-news-agentic",
                "--since", SINCE,
                "--until", UNTIL,
                "--max-rows", str(AGENTIC_MAX_ROWS),
                "--upload-s3",
            ],
            env=settings.llm_env(),
            settings=settings,
            execution_timeout=timedelta(hours=2),
            memory_limit="2Gi",
            doc_md=(
                "LLM enrichment (`FinancialMetricsTask`) of the articles in the window that are not "
                "enriched yet -> Postgres `financial_news_transformed` and "
                "`s3://<bucket>/news/.../agentic=true/`. Skips what is already enriched."
            ),
        )
        export_raw_news_to_s3 >> agentic_transform_news
