#!/usr/bin/env python3
"""
ETL Command Line Interface

Provides CLI commands for production ETL operations:
- ingest-stocks: Read stocks from PostgreSQL with date filters
- ingest-news: Read news from PostgreSQL with date filters  
- transform-stocks: Apply stock transformations
- transform-news: Apply NLP transformations
- transform-news-agentic: LLM (agentic) enrichment of news; skips articles already enriched
- export-genai: Export to JSONL for GenAI/RAG
- register-model: Register a Hugging Face classifier in the MLflow Model Registry
- evaluate-news-signal: Score sentiment backends against BTC forward returns (MLflow runs)

When MLFLOW_TRACKING_URI is set (docker compose --profile mlops) every transform/export
command records an MLflow run with params, data-quality metrics and a sample artifact.

Usage:
    PYTHONPATH=src python -m pipelines.etl_cli ingest-stocks --since 2026-01-01 --until 2026-01-28
    PYTHONPATH=src python -m pipelines.etl_cli transform-news --date 2026-01-27
    PYTHONPATH=src python -m pipelines.etl_cli export-genai --date 2026-01-27 --output genai.jsonl

    Or after pip install -e .:
    python -m pipelines.etl_cli transform-news --date 2026-01-27
"""

import argparse
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, List

import pandas as pd

from config.settings import get_settings
from core.logging import get_logger
from Storage.CloudStorage import CloudStorageProvider
from export.genai_export import export_to_s3_jsonl

logger = get_logger(__name__)


# ============================================================================
# Ingestion Commands
# ============================================================================

def ingest_stocks(
    since: Optional[str] = None,
    until: Optional[str] = None,
    books: Optional[List[str]] = None,
    output: Optional[str] = None,
    upload_s3: bool = False
) -> pd.DataFrame:
    """
    Ingest stocks from PostgreSQL with optional date filtering.
    
    Args:
        since: Start date (YYYY-MM-DD)
        until: End date (YYYY-MM-DD)
        books: List of book symbols to filter
        output: Optional CSV output path
        upload_s3: Upload to S3
    
    Returns:
        DataFrame with stock data
    """
    logger.info("=" * 60)
    logger.info("INGEST STOCKS")
    logger.info("=" * 60)
    
    # Connect to database (lazy import to avoid hard dependency during tooling/tests)
    from storage.postgres.pgConn import PgConn
    from storage.postgres import PostgresSQL_table_queries

    pg_conn = PgConn(PostgresSQL_table_queries.HISTORICAL_CRYPTO_STOCKS_TABLE_NAME)
    
    # Get data with optional book filter
    logger.info(f"Fetching stocks from database...")
    if books:
        logger.info(f"  Books: {books}")
        df = pg_conn.get_stocks_prices(book_names=books)
    else:
        df = pg_conn.get_stocks_prices()
    
    logger.info(f"Retrieved {len(df)} records")
    
    # Date filtering
    if since or until:
        df['date'] = pd.to_datetime(df['date'])
        
        if since:
            since_date = pd.to_datetime(since)
            df = df[df['date'] >= since_date]
            logger.info(f"Filtered since {since}: {len(df)} records")
        
        if until:
            until_date = pd.to_datetime(until)
            df = df[df['date'] <= until_date]
            logger.info(f"Filtered until {until}: {len(df)} records")
    
    # Save to CSV if requested
    if output:
        output_path = Path(output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(output_path, index=False)
        logger.info(f"Saved to {output_path}")
    
    # Upload to S3 if requested
    if upload_s3:
        settings = get_settings()
        if settings.aws.default_bucket:
            aws = CloudStorageProvider.AWS()
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            file_name = f"stocks_raw_{timestamp}"
            prefix = "raw/stocks"
            
            aws.upload_dataframe_to_csv(
                df,
                settings.aws.default_bucket,
                file_name,
                prefix
            )
            logger.info(f"Uploaded to s3://{settings.aws.default_bucket}/{prefix}/{file_name}.csv")
    
    pg_conn.close_connection()
    
    logger.info(f"Ingestion complete: {len(df)} records")
    return df


def ingest_news(
    date: Optional[str] = None,
    since: Optional[str] = None,
    until: Optional[str] = None,
    output: Optional[str] = None,
    upload_s3: bool = False
) -> pd.DataFrame:
    """
    Ingest news from PostgreSQL with optional date filtering.
    
    Args:
        date: Specific date to filter (YYYY-MM-DD)
        since: Start date (YYYY-MM-DD)
        until: End date (YYYY-MM-DD)
        output: Optional CSV output path
        upload_s3: Upload to S3
    
    Returns:
        DataFrame with news data
    """
    logger.info("=" * 60)
    logger.info("INGEST NEWS")
    logger.info("=" * 60)
    
    # Connect to database (lazy import to avoid hard dependency during tooling/tests)
    from storage.postgres.pgConn import PgConn
    from storage.postgres import PostgresSQL_table_queries

    table_name = PostgresSQL_table_queries.FINANCIAL_NEWS_TABLE_NAME
    pg_conn = PgConn(table_name)
    
    # Get data
    logger.info(f"Fetching news from database table: {table_name}...")
    df = pg_conn.get_financial_news()
    
    logger.info(f"Retrieved {len(df)} records")
    
    # Date filtering
    if date or since or until:
        # Convert datetime column to date
        df['date'] = pd.to_datetime(df['datetime']).dt.date
        
        if date:
            filter_date = pd.to_datetime(date).date()
            df = df[df['date'] == filter_date]
            logger.info(f"Filtered for date {date}: {len(df)} records")
        else:
            if since:
                since_date = pd.to_datetime(since).date()
                df = df[df['date'] >= since_date]
                logger.info(f"Filtered since {since}: {len(df)} records")
            
            if until:
                until_date = pd.to_datetime(until).date()
                df = df[df['date'] <= until_date]
                logger.info(f"Filtered until {until}: {len(df)} records")
        
        # Drop temporary date column
        df = df.drop(columns=['date'])
    
    # Save to CSV if requested
    if output:
        output_path = Path(output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(output_path, index=False)
        logger.info(f"Saved to {output_path}")
    
    # Upload to S3 if requested
    if upload_s3:
        settings = get_settings()
        if settings.aws.default_bucket:
            aws = CloudStorageProvider.AWS()
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            file_name = f"news_raw_{timestamp}"
            prefix = "raw/news"
            
            aws.upload_dataframe_to_csv(
                df,
                settings.aws.default_bucket,
                file_name,
                prefix
            )
            logger.info(f"Uploaded to s3://{settings.aws.default_bucket}/{prefix}/{file_name}.csv")
    
    pg_conn.close_connection()
    
    logger.info(f"Ingestion complete: {len(df)} records")
    return df


# ============================================================================
# Transformation Commands
# ============================================================================

def transform_stocks(
    input_file: Optional[str] = None,
    since: Optional[str] = None,
    until: Optional[str] = None,
    books: Optional[List[str]] = None,
    output: Optional[str] = None,
    upload_s3: bool = False
) -> pd.DataFrame:
    """
    Transform stock data with returns, volatility, and indicators.
    
    Args:
        input_file: Optional CSV input file (if None, ingests from DB)
        since: Start date for DB ingestion
        until: End date for DB ingestion
        books: Book symbols to filter
        output: Output CSV path
        upload_s3: Upload to S3
    
    Returns:
        Transformed DataFrame
    """
    logger.info("=" * 60)
    logger.info("TRANSFORM STOCKS")
    logger.info("=" * 60)
    
    from ml.tracking import stocks_metrics, tracked_run

    params = {"since": since, "until": until, "books": books, "input_file": input_file, "upload_s3": upload_s3}
    with tracked_run("transform_stocks", experiment="etl-stocks", params=params) as run:
        # Load data
        if input_file:
            logger.info(f"Loading data from {input_file}")
            df = pd.read_csv(input_file)
        else:
            df = ingest_stocks(since=since, until=until, books=books)
        run.log_metrics({"rows_in": len(df)})
        
        # Transform
        from transform.stocks.stock_transformers import StockTransformationPipeline
        
        pipeline = StockTransformationPipeline()
        transformed = pipeline.transform(df)
        
        logger.info(f"Transformation complete: {len(transformed)} records")
        run.log_metrics(stocks_metrics(transformed))
        run.log_dataframe_sample(transformed, "stocks_transformed_sample.csv")
        
        # Save output
        if output:
            output_path = Path(output)
            output_path.parent.mkdir(parents=True, exist_ok=True)
            transformed.to_csv(output_path, index=False)
            logger.info(f"Saved transformed data to {output_path}")
        
        # Upload to S3
        if upload_s3:
            settings = get_settings()
            if settings.aws.default_bucket:
                aws = CloudStorageProvider.AWS()
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                file_name = f"stocks_transformed_{timestamp}"
                prefix = "transformed/stocks"
                
                aws.upload_dataframe_to_csv(
                    transformed,
                    settings.aws.default_bucket,
                    file_name,
                    prefix
                )
                s3_uri = f"s3://{settings.aws.default_bucket}/{prefix}/{file_name}.csv"
                logger.info(f"Uploaded to {s3_uri}")
                run.set_tags({"s3_uri": s3_uri})
    
    return transformed


def transform_news(
    input_file: Optional[str] = None,
    date: Optional[str] = None,
    since: Optional[str] = None,
    until: Optional[str] = None,
    output: Optional[str] = None,
    upload_s3: bool = False,
    sentiment_backend: str = "vader",
    sentiment_model: Optional[str] = None,
) -> pd.DataFrame:
    """
    Transform news data with NLP (sentiment, intent, keywords, tickers).
    
    Args:
        input_file: Optional CSV input file
        date: Specific date to filter
        since: Start date
        until: End date
        output: Output CSV path
        upload_s3: Upload to S3
        sentiment_backend: Sentiment analysis backend
        sentiment_model: Model for the 'transformers' backend (HF id, alias such as
            ``finbert-tone`` or MLflow URI ``models:/news-sentiment@champion``)
    
    Returns:
        Transformed DataFrame
    """
    logger.info("=" * 60)
    logger.info("TRANSFORM NEWS")
    logger.info("=" * 60)
    
    from ml.tracking import news_metrics, tracked_run

    params = {
        "date": date, "since": since, "until": until, "input_file": input_file,
        "sentiment_backend": sentiment_backend, "sentiment_model": sentiment_model, "upload_s3": upload_s3,
    }
    with tracked_run("transform_news", experiment="etl-news", params=params) as run:
        # Load data
        if input_file:
            logger.info(f"Loading data from {input_file}")
            df = pd.read_csv(input_file)
        else:
            df = ingest_news(date=date, since=since, until=until)
        run.log_metrics({"rows_in": len(df)})
        
        # Transform
        from transform.news.text_transformers import TextTransformationPipeline
        
        pipeline = TextTransformationPipeline(
            sentiment_backend=sentiment_backend,
            sentiment_model=sentiment_model,
            extract_tickers=True
        )
        if pipeline.sentiment_model_uri:
            run.log_params({"sentiment_model_uri": pipeline.sentiment_model_uri})
        transformed = pipeline.transform(df)
        
        logger.info(f"Transformation complete: {len(transformed)} records")
        run.log_metrics(news_metrics(transformed))
        
        from pipelines.etl_transform import _prepare_news_dataframe_for_csv
        df_for_csv = _prepare_news_dataframe_for_csv(transformed)
        run.log_dataframe_sample(df_for_csv, "news_transformed_sample.csv")
        
        # Save output (one logical row per line for correct column alignment)
        if output:
            output_path = Path(output)
            output_path.parent.mkdir(parents=True, exist_ok=True)
            df_for_csv.to_csv(output_path, index=False)
            logger.info(f"Saved transformed data to {output_path}")
        
        # Upload to S3
        if upload_s3:
            settings = get_settings()
            if settings.aws.default_bucket:
                aws = CloudStorageProvider.AWS()
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                file_name = f"news_transformed_{timestamp}"
                prefix = "transformed/news"
                
                aws.upload_dataframe_to_csv(
                    df_for_csv,
                    settings.aws.default_bucket,
                    file_name,
                    prefix
                )
                s3_uri = f"s3://{settings.aws.default_bucket}/{prefix}/{file_name}.csv"
                logger.info(f"Uploaded to {s3_uri}")
                run.set_tags({"s3_uri": s3_uri})
    
    return transformed


def transform_news_agentic(
    date: Optional[str] = None,
    since: Optional[str] = None,
    until: Optional[str] = None,
    max_rows: Optional[int] = None,
    save_every: Optional[int] = None,
    reprocess: bool = False,
    upload_s3: bool = False,
    provider: Optional[str] = None,
) -> dict:
    """
    Enrich news with the LLM (agentic transform, ``FinancialMetricsTask``).

    Same flow as ``notebooks/etl/ETL-Transform-Text.ipynb`` with ``USE_AGENTIC_ONLY = True``:
    raw news -> LLM -> Postgres ``financial_news_transformed`` (``agentic_enabled = true``)
    and, with ``upload_s3``, the ``agentic=true/`` per-article and day CSVs. Articles that
    already have a successful enrichment are skipped, so the command is safe to schedule.

    Args:
        date: Specific date to enrich
        since: Start date
        until: End date
        max_rows: Cap on LLM calls for this run (oldest articles first); None or <= 0 = no cap
        save_every: Persist after this many rows (default 25)
        reprocess: Enrich again even when a successful enrichment is stored
        upload_s3: Upload per-article and day CSVs to S3
        provider: LLM provider (openai, claude); default LLM_PROVIDER

    Returns:
        Counts of the run (see ``pipelines.agentic_news.AgenticNewsResult``)
    """
    logger.info("=" * 60)
    logger.info("TRANSFORM NEWS (AGENTIC / LLM)")
    logger.info("=" * 60)

    from pipelines.agentic_news import DEFAULT_SAVE_EVERY, run_agentic_news_etl

    result = run_agentic_news_etl(
        since=since,
        until=until,
        date=date,
        max_rows=max_rows,
        save_every=DEFAULT_SAVE_EVERY if save_every is None else save_every,
        reprocess=reprocess,
        upload_s3=upload_s3,
        provider=provider,
    )
    summary = result.to_dict()
    logger.info("Agentic transform complete: %s", summary)
    # The ETL image does not show INFO logs on the console, so print the outcome for the
    # Airflow task log (like the progress lines of AgenticTextEnricher).
    print(
        "Agentic transform: {in_window} articles in window, {already_enriched} already enriched, "
        "{attempted} sent to the LLM, {saved} saved, {failed} failed, "
        "{deferred} left for the next run, {s3_objects} S3 objects written".format(**summary)
    )
    return summary


# ============================================================================
# Export Commands
# ============================================================================

def export_genai(
    input_file: Optional[str] = None,
    date: Optional[str] = None,
    output: Optional[str] = None,
    upload_s3: bool = False,
    include_embeddings: bool = False,
    since: Optional[str] = None,
    until: Optional[str] = None,
) -> int:
    """
    Export news to JSONL format for GenAI/RAG applications.
    
    Args:
        input_file: Transformed news CSV file
        date: Date to filter (if ingesting from DB)
        output: Output JSONL path
        upload_s3: Upload to S3
        include_embeddings: Generate and include embeddings
        since: Start date (YYYY-MM-DD) when ingesting a range from DB (ignored if ``date`` set)
        until: End date (YYYY-MM-DD) when ingesting a range from DB (ignored if ``date`` set)
    
    Returns:
        Number of records exported
    """
    logger.info("=" * 60)
    logger.info("EXPORT FOR GENAI")
    logger.info("=" * 60)
    
    from ml.tracking import tracked_run

    params = {
        "date": date, "since": since, "until": until, "input_file": input_file,
        "include_embeddings": include_embeddings, "upload_s3": upload_s3,
    }
    with tracked_run("export_genai", experiment="etl-news", params=params) as run:
        # Load data
        if input_file:
            logger.info(f"Loading data from {input_file}")
            df = pd.read_csv(input_file)
        else:
            # Get transformed data
            logger.info("Fetching and transforming news...")
            df = transform_news(date=date, since=since, until=until)
        
        # Generate embeddings if requested
        if include_embeddings:
            from export.genai_export import generate_embeddings
            logger.info("Generating embeddings...")
            df = generate_embeddings(df)
        
        # Export to JSONL
        from export.genai_export import export_to_jsonl
        
        if not output:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            output = f"output/genai_news_{timestamp}.jsonl"
        
        count = export_to_jsonl(
            df,
            output,
            include_embeddings=include_embeddings
        )
        run.log_metrics({"records_exported": count})
        
        # Upload to S3 if requested
        if upload_s3:
            from export.genai_export import export_to_s3_jsonl
            
            settings = get_settings()
            if settings.aws.default_bucket:
                now = datetime.now()
                timestamp = now.strftime("%Y%m%d_%H%M%S")
                # Use partitioned path similar to CSV exports, but with format=jsonl
                date_path = f"year={now.year}/month={now.month:02}/day={now.day:02}"
                file_name = f"news_genai_{timestamp}"
                prefix = f"genai/news/{date_path}"
                
                s3_uri = export_to_s3_jsonl(
                    df,
                    settings.aws.default_bucket,
                    prefix,
                    file_name,
                    include_embeddings=include_embeddings
                )
                run.set_tags({"s3_uri": s3_uri})
    
    logger.info(f"GenAI export complete: {count} records")
    return count


def export_genai_to_s3_from_db(
    date: Optional[str] = None,
    since: Optional[str] = None,
    until: Optional[str] = None,
    include_embeddings: bool = False,
    batch_types: Optional[List[str]] = None,
    use_agentic_only: bool = False,
) -> List[str]:
    """
    End-to-end helper: extract news from Postgres, transform, export to JSONL, and upload to S3.

    This is equivalent to running:
      1) ingest-news/transform-news for the given date
      2) export to JSONL
      3) upload one or more JSONL files to S3 under partitioned paths with format=jsonl,
         mirroring the CSV transformed-news batch convention (run/week/month/year/day).

    Args:
        date: Optional date filter (YYYY-MM-DD) for news ingestion (single day).
        since: Optional start date (YYYY-MM-DD) for range ingestion (used when use_agentic_only=True).
        until: Optional end date (YYYY-MM-DD) for range ingestion (used when use_agentic_only=True).
        include_embeddings: Whether to generate and include embeddings.
        batch_types: Optional list of batch types to export: any of
            ['run', 'week', 'month', 'year', 'day']. Defaults to ['day'].
        use_agentic_only: If True, skip VADER/NLTK sentiment and run the
            agentic-only enrichment path (FinancialMetricsTask) over
            ingest_news(since, until) results, similar to the main ETL notebook.

    Returns:
        List of S3 URIs of the uploaded JSONL files (one per batch_type/partition).
    """
    # Choose data source and transformation path.
    if use_agentic_only:
        # Agentic-only path: reuse the same components as ETL-Transform-Text.ipynb
        from pipelines.etl_cli import ingest_news as _ingest_news
        from agents.registry import get_llm_client
        from agents.transforms.agentic_transform import AgenticTextEnricher, FinancialMetricsTask

        # Prefer SINCE/UNTIL if provided; fall back to single date.
        ingest_since = since or date
        ingest_until = until or ingest_since

        df_raw = _ingest_news(date=None, since=ingest_since, until=ingest_until)
        if df_raw is None or df_raw.empty:
            df = pd.DataFrame()
        else:
            settings = get_settings()
            provider = getattr(settings.agent, "provider", "openai")
            client = get_llm_client(provider)
            enricher = AgenticTextEnricher(client=client, task=FinancialMetricsTask())
            df = enricher.enrich_dataframe(df_raw, max_rows=None)
    else:
        # Reuse transform_news so we leverage the existing ETL transformation logic
        # (VADER sentiment, intent, keywords, tickers). This path requires nltk.
        df = transform_news(date=date, since=since, until=until)

    if include_embeddings:
        from export.genai_export import generate_embeddings
        logger.info("Generating embeddings for GenAI export...")
        df = generate_embeddings(df)

    from pipelines.etl_transform import build_s3_key_news_batch

    settings = get_settings()
    # Prefer dedicated news bucket; fall back to default bucket if not set.
    bucket = getattr(settings.aws, "news_bucket", None) or settings.aws.default_bucket
    if not bucket:
        raise RuntimeError(
            "No news S3 bucket configured; set AWS_NEWS_BUCKET or AWS_DEFAULT_BUCKET in .env "
            "to enable GenAI JSONL export."
        )

    # Default to day-partitioned batch if not specified
    if batch_types is None:
        batch_types = ["day"]

    # Determine a representative partition datetime for S3 keys.
    # Prefer SINCE, then DATE, then current time.
    if since:
        part_dt = pd.to_datetime(since).to_pydatetime()
    elif date:
        part_dt = pd.to_datetime(date).to_pydatetime()
    else:
        part_dt = datetime.utcnow()

    uris: List[str] = []

    for batch_type in batch_types:
        # Use the same S3 path convention as transformed news batch,
        # but with format=jsonl instead of format=csv, and agentic=true segment.
        csv_key = build_s3_key_news_batch(batch_type, part_dt, agentic=True)
        # Example csv_key (day):
        # news/transformed/crypto/agentic=true/year=2025/month=05/day=08/format=csv/news_transformed_y2025_m05_d08.csv
        prefix_path, csv_file = csv_key.rsplit("/", 1)
        prefix_path = prefix_path.replace("format=csv", "format=jsonl")
        file_name = csv_file.replace(".csv", "")

        logger.info(
            "Exporting GenAI JSONL to S3 from DB (date=%s, batch_type=%s) with key pattern based on %s",
            date,
            batch_type,
            csv_key,
        )
        s3_uri = export_to_s3_jsonl(
            df,
            bucket_name=bucket,
            prefix_path=prefix_path,
            file_name=file_name,
            include_embeddings=include_embeddings,
        )
        logger.info("GenAI JSONL export complete: %s", s3_uri)
        uris.append(s3_uri)

    return uris


# ============================================================================
# MLOps Commands (MLflow Model Registry + signal evaluation)
# ============================================================================

def register_model(
    hf_id: str,
    name: str = "news-sentiment",
    alias: Optional[str] = None,
    task: str = "text-classification",
    description: Optional[str] = None,
) -> dict:
    """
    Download a Hugging Face text classifier and register it in the MLflow Model Registry.

    Example: register_model("ProsusAI/finbert", name="news-sentiment", alias="champion")
    afterwards ``transform-news --sentiment transformers --model models:/news-sentiment@champion``.
    """
    logger.info("=" * 60)
    logger.info("REGISTER MODEL")
    logger.info("=" * 60)
    from ml.registry import register_hf_text_classifier

    info = register_hf_text_classifier(hf_id, name=name, alias=alias, task=task, description=description)
    logger.info("Registered: %s", info.to_dict())
    return info.to_dict()


def evaluate_news_signal(
    since: str,
    until: str,
    backends: Optional[List[str]] = None,
    book: str = "btc_usd",
    horizons: Optional[List[str]] = None,
    archive_bucket: Optional[str] = None,
    archive_prefix: str = "trades_compacted",
    output: Optional[str] = None,
) -> dict:
    """
    Evaluate sentiment backends against BTC forward returns from the trading-bot Parquet archive.

    One MLflow run per backend (experiment ``news-signal-eval``). Returns the metrics per backend.
    """
    logger.info("=" * 60)
    logger.info("EVALUATE NEWS SIGNAL")
    logger.info("=" * 60)
    from ml.evaluation.news_signal import DEFAULT_HORIZONS, run_news_signal_evaluation

    results = run_news_signal_evaluation(
        since=since,
        until=until,
        backends=backends or ["vader"],
        book=book,
        horizons=horizons or list(DEFAULT_HORIZONS),
        archive_bucket_name=archive_bucket,
        archive_prefix=archive_prefix,
    )
    summary = {spec: ev.as_metrics() for spec, ev in results.items()}
    for spec, metrics in summary.items():
        logger.info("[%s] coverage=%.2f %s", spec, metrics.get("coverage", float("nan")),
                    {k: round(v, 4) for k, v in metrics.items() if k.endswith(("ic_spearman", "hit_rate"))})
    if output:
        import json
        output_path = Path(output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(summary, indent=2, default=str))
        logger.info("Saved evaluation summary to %s", output_path)
    return summary


# ============================================================================
# CLI Setup
# ============================================================================

def parse_book_list(value: str) -> List[str]:
    """Parse comma-separated book list."""
    return [b.strip() for b in value.split(',') if b.strip()]


def parse_csv_list(value: str) -> List[str]:
    """Parse a generic comma-separated list."""
    return [v.strip() for v in value.split(',') if v.strip()]


def main():
    """Main CLI entrypoint."""
    parser = argparse.ArgumentParser(
        description='ETL Command Line Interface for Financial Data',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Ingest stocks for date range
  python -m pipelines.etl_cli ingest-stocks --since 2026-01-01 --until 2026-01-28
  
  # Ingest specific books
  python -m pipelines.etl_cli ingest-stocks --books btc-usd,eth-usd
  
  # Transform stocks and upload to S3
  python -m pipelines.etl_cli transform-stocks --since 2026-01-01 --upload-s3
  
  # Ingest today's news
  python -m pipelines.etl_cli ingest-news --date 2026-01-27
  
  # Transform news with specific sentiment backend
  python -m pipelines.etl_cli transform-news --sentiment vader

  # Enrich news with the LLM (agentic transform); already-enriched articles are skipped
  python -m pipelines.etl_cli transform-news-agentic --since 2026-01-26 --until 2026-01-27 --max-rows 200 --upload-s3
  
  # Export for GenAI with embeddings
  python -m pipelines.etl_cli export-genai --date 2026-01-27 --embeddings

  # Register FinBERT in the MLflow Model Registry and use it
  python -m pipelines.etl_cli register-model --hf-id ProsusAI/finbert --name news-sentiment --alias champion
  python -m pipelines.etl_cli transform-news --sentiment transformers --model models:/news-sentiment@champion

  # Compare sentiment backends against BTC forward returns (needs TRADES_ARCHIVE_BUCKET)
  python -m pipelines.etl_cli evaluate-news-signal --since 2026-10-20 --until 2026-10-27 \\
      --backends vader,transformers:finbert-tone,llm --horizons 1h,4h,24h
        """
    )
    
    subparsers = parser.add_subparsers(dest='command', help='Command to execute')
    
    # Ingest stocks command
    ingest_stocks_parser = subparsers.add_parser(
        'ingest-stocks',
        help='Ingest stocks from PostgreSQL'
    )
    ingest_stocks_parser.add_argument('--since', help='Start date (YYYY-MM-DD)')
    ingest_stocks_parser.add_argument('--until', help='End date (YYYY-MM-DD)')
    ingest_stocks_parser.add_argument('--books', type=parse_book_list, help='Comma-separated book list')
    ingest_stocks_parser.add_argument('--output', help='Output CSV file path')
    ingest_stocks_parser.add_argument('--upload-s3', action='store_true', help='Upload to S3')
    
    # Ingest news command
    ingest_news_parser = subparsers.add_parser(
        'ingest-news',
        help='Ingest news from PostgreSQL'
    )
    ingest_news_parser.add_argument('--date', help='Specific date (YYYY-MM-DD)')
    ingest_news_parser.add_argument('--since', help='Start date (YYYY-MM-DD)')
    ingest_news_parser.add_argument('--until', help='End date (YYYY-MM-DD)')
    ingest_news_parser.add_argument('--output', help='Output CSV file path')
    ingest_news_parser.add_argument('--upload-s3', action='store_true', help='Upload to S3')
    
    # Transform stocks command
    transform_stocks_parser = subparsers.add_parser(
        'transform-stocks',
        help='Transform stock data with indicators'
    )
    transform_stocks_parser.add_argument('--input', help='Input CSV file (if not ingesting)')
    transform_stocks_parser.add_argument('--since', help='Start date for ingestion')
    transform_stocks_parser.add_argument('--until', help='End date for ingestion')
    transform_stocks_parser.add_argument('--books', type=parse_book_list, help='Book symbols')
    transform_stocks_parser.add_argument('--output', help='Output CSV file path')
    transform_stocks_parser.add_argument('--upload-s3', action='store_true', help='Upload to S3')
    
    # Transform news command
    transform_news_parser = subparsers.add_parser(
        'transform-news',
        help='Transform news with NLP (sentiment, intent, keywords)'
    )
    transform_news_parser.add_argument('--input', help='Input CSV file')
    transform_news_parser.add_argument('--date', help='Specific date for ingestion')
    transform_news_parser.add_argument('--since', help='Start date for ingestion')
    transform_news_parser.add_argument('--until', help='End date for ingestion')
    transform_news_parser.add_argument('--sentiment', default='vader', choices=['vader', 'textblob', 'transformers'])
    transform_news_parser.add_argument('--model', help="Model for --sentiment transformers: HF id, alias (finbert-tone) or models:/name@alias")
    transform_news_parser.add_argument('--output', help='Output CSV file path')
    transform_news_parser.add_argument('--upload-s3', action='store_true', help='Upload to S3')

    # Agentic (LLM) news transform command
    agentic_news_parser = subparsers.add_parser(
        'transform-news-agentic',
        help='Enrich news with the LLM (agentic transform); skips articles already enriched'
    )
    agentic_news_parser.add_argument('--date', help='Specific date to enrich')
    agentic_news_parser.add_argument('--since', help='Start date (YYYY-MM-DD)')
    agentic_news_parser.add_argument('--until', help='End date (YYYY-MM-DD)')
    agentic_news_parser.add_argument('--max-rows', type=int, help='Cap on LLM calls for this run, oldest articles first (0 = no cap)')
    agentic_news_parser.add_argument('--save-every', type=int, help='Persist after this many rows (default 25)')
    agentic_news_parser.add_argument('--reprocess', action='store_true', help='Enrich again even when a successful enrichment is stored')
    agentic_news_parser.add_argument('--upload-s3', action='store_true', help='Upload per-article and day CSVs (agentic=true/ paths)')
    agentic_news_parser.add_argument('--provider', help='LLM provider: openai or claude (default: LLM_PROVIDER)')
    
    # Export GenAI command
    export_genai_parser = subparsers.add_parser(
        'export-genai',
        help='Export to JSONL for GenAI/RAG'
    )
    export_genai_parser.add_argument('--input', help='Transformed news CSV')
    export_genai_parser.add_argument('--date', help='Date to filter')
    export_genai_parser.add_argument('--since', help='Start date for ingestion (YYYY-MM-DD)')
    export_genai_parser.add_argument('--until', help='End date for ingestion (YYYY-MM-DD)')
    export_genai_parser.add_argument('--output', help='Output JSONL file path')
    export_genai_parser.add_argument('--embeddings', action='store_true', help='Generate embeddings')
    export_genai_parser.add_argument('--upload-s3', action='store_true', help='Upload to S3')
    
    # Register model command (MLflow Model Registry)
    register_model_parser = subparsers.add_parser(
        'register-model',
        help='Register a Hugging Face text classifier in the MLflow Model Registry'
    )
    register_model_parser.add_argument('--hf-id', required=True, help='Hugging Face model id or alias (finbert, finbert-tone, twitter-roberta)')
    register_model_parser.add_argument('--name', default='news-sentiment', help='Registered model name')
    register_model_parser.add_argument('--alias', help='Alias to point at the new version, e.g. champion')
    register_model_parser.add_argument('--task', default='text-classification', help='transformers pipeline task')
    register_model_parser.add_argument('--description', help='Model version description')
    
    # Evaluate news signal command
    eval_parser = subparsers.add_parser(
        'evaluate-news-signal',
        help='Evaluate sentiment backends against BTC forward returns (MLflow runs)'
    )
    eval_parser.add_argument('--since', required=True, help='Start date (YYYY-MM-DD)')
    eval_parser.add_argument('--until', required=True, help='End date (YYYY-MM-DD)')
    eval_parser.add_argument('--backends', type=parse_csv_list, default=['vader'],
                             help='Comma-separated: vader,textblob,transformers,transformers:finbert-tone,models:/news-sentiment@champion,'
                                  'llm (stored agentic scores; llm:forward_sentiment picks another llm_* column)')
    eval_parser.add_argument('--book', default='btc_usd', help='Archive book (btc_usd, btc_mxn)')
    eval_parser.add_argument('--horizons', type=parse_csv_list, default=['1h', '4h', '24h'], help='Comma-separated horizons')
    eval_parser.add_argument('--archive-bucket', help='Trades archive bucket (default: TRADES_ARCHIVE_BUCKET)')
    eval_parser.add_argument('--archive-prefix', default='trades_compacted', help='Archive prefix')
    eval_parser.add_argument('--output', help='Write the metrics summary JSON here')
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return 1
    
    try:
        # Execute command
        if args.command == 'ingest-stocks':
            ingest_stocks(
                since=args.since,
                until=args.until,
                books=args.books,
                output=args.output,
                upload_s3=args.upload_s3
            )
        
        elif args.command == 'ingest-news':
            ingest_news(
                date=args.date,
                since=args.since,
                until=args.until,
                output=args.output,
                upload_s3=args.upload_s3
            )
        
        elif args.command == 'transform-stocks':
            transform_stocks(
                input_file=args.input,
                since=args.since,
                until=args.until,
                books=args.books,
                output=args.output,
                upload_s3=args.upload_s3
            )
        
        elif args.command == 'transform-news':
            transform_news(
                input_file=args.input,
                date=args.date,
                since=args.since,
                until=args.until,
                output=args.output,
                upload_s3=args.upload_s3,
                sentiment_backend=args.sentiment,
                sentiment_model=args.model,
            )
        
        elif args.command == 'transform-news-agentic':
            transform_news_agentic(
                date=args.date,
                since=args.since,
                until=args.until,
                max_rows=args.max_rows,
                save_every=args.save_every,
                reprocess=args.reprocess,
                upload_s3=args.upload_s3,
                provider=args.provider,
            )
        
        elif args.command == 'export-genai':
            export_genai(
                input_file=args.input,
                date=args.date,
                output=args.output,
                upload_s3=args.upload_s3,
                include_embeddings=args.embeddings,
                since=args.since,
                until=args.until,
            )
        
        elif args.command == 'register-model':
            register_model(
                hf_id=args.hf_id,
                name=args.name,
                alias=args.alias,
                task=args.task,
                description=args.description,
            )
        
        elif args.command == 'evaluate-news-signal':
            evaluate_news_signal(
                since=args.since,
                until=args.until,
                backends=args.backends,
                book=args.book,
                horizons=args.horizons,
                archive_bucket=args.archive_bucket,
                archive_prefix=args.archive_prefix,
                output=args.output,
            )
        
        logger.info("\n" + "=" * 60)
        logger.info("SUCCESS")
        logger.info("=" * 60)
        return 0
        
    except Exception as e:
        logger.error(f"Command failed: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
