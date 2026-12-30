"""
stocks_pipeline — Yahoo Finance historical prices for Bitso books: scrape -> raw to S3 -> transform.

    scrape_stocks ──> export_raw_stocks_to_s3 ──> transform_stocks
    (scraper img)     (etl img: ingest-stocks)     (etl img: transform-stocks)

* ``scrape_stocks`` executes ``WebScraping/notebooks/StockCollector.ipynb`` headlessly
  (``WebScraping/run_stock_collector.py``): for every Bitso USD book it stores the most recent
  ``STOCK_SCRAPE_MAX_ROWS`` daily OHLCV rows in Postgres ``historical_crypto_stocks``
  (``UNIQUE(book, date)`` -> re-runs are idempotent).
* ``export_raw_stocks_to_s3`` uploads the freshly scraped window (``FA_STOCKS_RAW_LOOKBACK_DAYS``)
  as CSV to ``s3://<bucket>/raw/stocks/``.
* ``transform_stocks`` recomputes returns / volatility / indicators over a longer window
  (``FA_STOCKS_TRANSFORM_LOOKBACK_DAYS``, default 90 days — rolling indicators need history) and
  uploads to ``s3://<bucket>/transformed/stocks/``.

Schedule: once a day at 23:30 UTC (``FA_STOCKS_SCHEDULE``). Late in the UTC day on purpose:
the collector also stores the candle of the day that is still in progress, and an existing
``(book, date)`` row is never updated (``ON CONFLICT DO NOTHING``). A run shortly after
midnight would therefore keep a nearly empty candle for that day; at 23:30 it is almost
complete, and one retry still fits in before midnight.

Settings (Airflow Variables or env, see dags/financial_pipeline/config.py):
  FA_RUNNER, FA_STOCKS_SCHEDULE, FA_STOCK_SCRAPE_MAX_ROWS, FA_STOCKS_BOOKS,
  FA_STOCKS_RAW_LOOKBACK_DAYS, FA_STOCKS_TRANSFORM_LOOKBACK_DAYS, FA_AWS_DEFAULT_BUCKET, ...
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG

from financial_pipeline.config import load_settings, setting, setting_int
from financial_pipeline.operators import ROLE_ETL, ROLE_SCRAPER, default_args, make_container_task

settings = load_settings()

SCHEDULE = setting("FA_STOCKS_SCHEDULE", "30 23 * * *")
MAX_ROWS = setting_int("FA_STOCK_SCRAPE_MAX_ROWS", 8)
BOOKS = setting("FA_STOCKS_BOOKS", None)  # optional comma-separated filter for the ETL steps
RAW_LOOKBACK_DAYS = setting_int("FA_STOCKS_RAW_LOOKBACK_DAYS", 7)
TRANSFORM_LOOKBACK_DAYS = setting_int("FA_STOCKS_TRANSFORM_LOOKBACK_DAYS", 90)

UNTIL = "{{ data_interval_end | ds }}"
RAW_SINCE = "{{ macros.ds_add(data_interval_end | ds, -%d) }}" % RAW_LOOKBACK_DAYS
TRANSFORM_SINCE = "{{ macros.ds_add(data_interval_end | ds, -%d) }}" % TRANSFORM_LOOKBACK_DAYS
BOOKS_ARGS = ["--books", BOOKS] if BOOKS else []

with DAG(
    dag_id="stocks_pipeline",
    description="Scrape Yahoo Finance historical prices for Bitso books, land raw data in S3, compute indicators",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args=default_args(settings),
    tags=["financial-analysis", "stocks", settings.runner],
    doc_md=__doc__,
) as dag:

    scrape_stocks = make_container_task(
        "scrape_stocks",
        role=ROLE_SCRAPER,
        arguments=["python", "WebScraping/run_stock_collector.py"],
        env={
            "STOCK_SCRAPE_MAX_ROWS": str(MAX_ROWS),
            "NOTEBOOK_TIMEOUT_SECONDS": str(2 * 60 * 60),
        },
        settings=settings,
        execution_timeout=timedelta(hours=2, minutes=30),
        cpu_request="500m",
        memory_request="1Gi",
        memory_limit="3Gi",
        doc_md="Runs StockCollector.ipynb headlessly (Selenium + Chrome) and stores OHLCV rows in Postgres.",
    )

    export_raw_stocks_to_s3 = make_container_task(
        "export_raw_stocks_to_s3",
        role=ROLE_ETL,
        arguments=["ingest-stocks", "--since", RAW_SINCE, "--until", UNTIL, *BOOKS_ARGS, "--upload-s3"],
        settings=settings,
        execution_timeout=timedelta(minutes=30),
        memory_limit="2Gi",
        doc_md="Reads the scraped window from Postgres and uploads the raw CSV to `s3://<bucket>/raw/stocks/`.",
    )

    transform_stocks = make_container_task(
        "transform_stocks",
        role=ROLE_ETL,
        arguments=[
            "transform-stocks",
            "--since", TRANSFORM_SINCE,
            "--until", UNTIL,
            *BOOKS_ARGS,
            "--upload-s3",
        ],
        settings=settings,
        execution_timeout=timedelta(hours=1),
        memory_request="1Gi",
        memory_limit="4Gi",
        doc_md="Returns / volatility / technical indicators -> `s3://<bucket>/transformed/stocks/`.",
    )

    scrape_stocks >> export_raw_stocks_to_s3 >> transform_stocks
