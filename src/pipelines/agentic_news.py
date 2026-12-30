"""
Agentic (LLM) news enrichment as an unattended, repeatable batch step.

This is the flow of ``notebooks/etl/ETL-Transform-Text.ipynb`` with ``USE_AGENTIC_ONLY = True``
(ingest raw news -> ``AgenticTextEnricher(FinancialMetricsTask)`` -> Postgres
``financial_news_transformed`` -> S3 ``agentic=true/``), packaged so that Airflow
(``agentic_transform_news`` in ``dags/news_pipeline_dag.py``) or the CLI
(``python -m pipelines.etl_cli transform-news-agentic``) can run it every few hours:

* **Incremental** - an article that already has a successful LLM enrichment is skipped, so
  overlapping run windows never pay for the same article twice.
* **Bounded** - ``max_rows`` caps the LLM calls of one run. The oldest articles go first; the
  rest is picked up by the next run.
* **Durable** - results are saved every ``save_every`` rows, so an interrupted run keeps what
  it already paid for.
* **Strict about failures** - a row whose LLM call failed is *not* saved (the next run retries
  it), and a run in which every call failed raises instead of reporting success.

S3 layout is the notebook's: one CSV per article under ``news/crypto/agentic=true/...`` and one
CSV per article day under ``news/transformed/crypto/agentic=true/year=/month=/day=/``. The day
file is rebuilt from Postgres on every run, so it always holds *all* enriched articles of that
day and not only the ones enriched by the latest run.
"""

from __future__ import annotations

import json
import os
from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List, Optional, Sequence

import pandas as pd

from core.logging import get_logger
from pipelines.etl_transform import (
    _ensure_news_transformed_table,
    build_s3_key_news_per_article,
    save_transformed_news_to_postgres,
    upload_dataframe_to_s3_key,
    upload_news_batches_to_s3,
)

logger = get_logger(__name__)

DEFAULT_SAVE_EVERY = 25

# llm_* columns of financial_news_transformed (storage/postgres/PostgresSQL_table_queries.py).
LLM_COLUMNS = (
    "llm_summary", "llm_themes", "llm_entities", "llm_financial_metrics", "llm_error",
    "llm_ticker", "llm_event_type", "llm_overall_sentiment", "llm_forward_sentiment",
    "llm_surprise_score", "llm_risk_score", "llm_uncertainty_score", "llm_impact_strength",
    "llm_immediacy", "llm_impact_horizon", "llm_confidence", "llm_novelty_score",
    "llm_sentiment_label", "llm_impact_level", "llm_signal", "llm_actionable",
    "llm_sectors", "llm_key_facts",
)


# ------------------------------------------------------------------------------------------
# Small value helpers
# ------------------------------------------------------------------------------------------

def _is_missing(value: Any) -> bool:
    """None / NaN / NaT / pd.NA. Lists and dicts are never missing."""
    if value is None:
        return True
    if isinstance(value, (list, tuple, dict, set)):
        return False
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _key(value: Any) -> str:
    """Normalised article id / href used for matching ('' when missing)."""
    if _is_missing(value):
        return ""
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).strip()


def _has_error(value: Any) -> bool:
    return not _is_missing(value) and str(value).strip() != ""


def _db_value(value: Any) -> Any:
    """Python value -> something psycopg2 can adapt (JSON text for lists/dicts)."""
    if _is_missing(value):
        return None
    if isinstance(value, (list, tuple, dict)):
        return json.dumps(value)
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        try:
            return value.item()  # numpy scalar -> Python scalar
        except (AttributeError, ValueError):
            return value
    return value


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _llm_client(provider: Optional[str] = None):
    """
    LLM client for the enrichment.

    ``settings.agent`` cannot be relied on: on the ETL image ``config`` resolves to the
    repo-root package (``/app`` precedes ``/app/src`` on PYTHONPATH), whose settings have no LLM
    section. In that case the documented ``LLM_PROVIDER`` / ``LLM_MODEL`` /
    ``LLM_API_KEY_ENV_VAR`` variables are read here; otherwise the registry builds the client
    from ``settings.agent`` as usual.
    """
    from agents.registry import get_llm_client
    from config.settings import get_settings

    agent = getattr(get_settings(), "agent", None)
    provider = (provider or getattr(agent, "provider", None) or os.getenv("LLM_PROVIDER") or "openai").strip().lower()
    if agent is not None:
        return get_llm_client(provider)

    from agents.base import AgentConfig

    config = AgentConfig(
        provider=provider,
        model=(os.getenv("LLM_MODEL") or "").strip() or None,
        api_key_env_var=(os.getenv("LLM_API_KEY_ENV_VAR") or "").strip() or None,
    )
    return get_llm_client(provider, config)


# ------------------------------------------------------------------------------------------
# Persistence
# ------------------------------------------------------------------------------------------

class AgenticNewsStore:
    """Persistence used by :func:`run_agentic_news_etl` (Postgres in production)."""

    def existing(self, ids: Sequence[str], hrefs: Sequence[str]) -> List[Dict[str, Any]]:
        """Rows of ``financial_news_transformed`` matching any id or href.

        Each row is a dict with ``id``, ``href``, ``agentic_enabled`` and ``llm_error``.
        """
        raise NotImplementedError

    def insert(self, enriched: pd.DataFrame) -> None:
        """Insert enriched articles that have no row yet."""
        raise NotImplementedError

    def update_llm_columns(self, enriched: pd.DataFrame, target_ids: Sequence[str]) -> None:
        """Write the llm_* columns of ``enriched`` onto the existing rows ``target_ids``."""
        raise NotImplementedError

    def fetch_llm_columns(self, ids: Sequence[str], columns: Sequence[str]) -> pd.DataFrame:
        """``id`` + ``columns`` of the successfully enriched rows among ``ids``."""
        raise NotImplementedError

    def close(self) -> None:
        """Release resources owned by the store."""


class PostgresAgenticNewsStore(AgenticNewsStore):
    """``financial_news_transformed`` in the project's Postgres database."""

    def __init__(self, pg_conn=None):
        from storage.postgres import PostgresSQL_table_queries as q
        from storage.postgres.pgConn import PgConn

        self._owns_connection = pg_conn is None
        self._pg = pg_conn or PgConn(q.FINANCIAL_NEWS_TABLE_NAME)
        self._table = q.FINANCIAL_NEWS_TRANSFORMED_TABLE_NAME
        _ensure_news_transformed_table(self._pg)

    @contextmanager
    def _cursor(self) -> Iterator[Any]:
        self._pg.ensure_connection()
        cursor = self._pg.connection.cursor()
        try:
            yield cursor
            self._pg.connection.commit()
        except Exception:
            self._pg.connection.rollback()
            raise
        finally:
            cursor.close()

    def existing(self, ids: Sequence[str], hrefs: Sequence[str]) -> List[Dict[str, Any]]:
        from psycopg2 import sql

        statement = sql.SQL(
            "SELECT id, href, agentic_enabled, llm_error FROM {} "
            "WHERE id = ANY(%s::text[]) OR href = ANY(%s::text[])"
        ).format(sql.Identifier(self._table))
        with self._cursor() as cursor:
            cursor.execute(statement, (list(ids), [h for h in hrefs if h]))
            rows = cursor.fetchall()
        return [dict(zip(("id", "href", "agentic_enabled", "llm_error"), row)) for row in rows]

    def insert(self, enriched: pd.DataFrame) -> None:
        # Same call as the notebook, so new rows look exactly like the ones it wrote.
        save_transformed_news_to_postgres(self._pg, enriched, agentic_enabled=True)

    def update_llm_columns(self, enriched: pd.DataFrame, target_ids: Sequence[str]) -> None:
        from psycopg2 import sql

        # Only the columns this enrichment produced, plus llm_error (cleared when absent), so
        # columns written by another task (e.g. llm_summary) and the NLP columns are left alone.
        columns = [c for c in LLM_COLUMNS if c in enriched.columns or c == "llm_error"]
        statement = sql.SQL(
            "UPDATE {} SET {}, agentic_enabled = TRUE, updated_at = CURRENT_TIMESTAMP WHERE id = %s"
        ).format(
            sql.Identifier(self._table),
            sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(c)) for c in columns),
        )
        with self._cursor() as cursor:
            for (_, row), target in zip(enriched.iterrows(), target_ids):
                values = [_db_value(row[c]) if c in row.index else None for c in columns]
                cursor.execute(statement, values + [target])

    def fetch_llm_columns(self, ids: Sequence[str], columns: Sequence[str]) -> pd.DataFrame:
        from psycopg2 import sql

        names = ["id", *columns]
        if not ids:
            return pd.DataFrame(columns=names)
        statement = sql.SQL(
            "SELECT {} FROM {} WHERE agentic_enabled AND id = ANY(%s::text[]) "
            "AND (llm_error IS NULL OR btrim(llm_error) = '')"
        ).format(sql.SQL(", ").join(map(sql.Identifier, names)), sql.Identifier(self._table))
        with self._cursor() as cursor:
            cursor.execute(statement, (list(ids),))
            rows = cursor.fetchall()
        return pd.DataFrame([dict(zip(names, row)) for row in rows], columns=names)

    def close(self) -> None:
        if self._owns_connection:
            self._pg.close_connection()


# ------------------------------------------------------------------------------------------
# Matching raw articles to stored rows
# ------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class _Match:
    stored_id: Optional[str]  # id of the row in financial_news_transformed, if there is one
    done: bool                # that row holds a successful LLM enrichment


def _match_articles(
    ids: Sequence[str], hrefs: Sequence[str], existing_rows: Sequence[Dict[str, Any]]
) -> List[_Match]:
    """Match by id first, then by href (``save_to_postgres`` treats an equal href as a duplicate)."""
    by_id: Dict[str, _Match] = {}
    by_href: Dict[str, _Match] = {}
    for row in existing_rows:
        stored_id = _key(row.get("id"))
        if not stored_id:
            continue
        match = _Match(stored_id, bool(row.get("agentic_enabled")) and not _has_error(row.get("llm_error")))
        by_id[stored_id] = match
        href = _key(row.get("href"))
        if href and (href not in by_href or match.done):
            by_href[href] = match
    nothing = _Match(None, False)
    return [by_id.get(i) or (by_href.get(h) if h else None) or nothing for i, h in zip(ids, hrefs)]


# ------------------------------------------------------------------------------------------
# Result
# ------------------------------------------------------------------------------------------

@dataclass
class AgenticNewsResult:
    """What one run did. ``pending - attempted`` articles are left for the next run."""

    in_window: int = 0         # articles in the requested window
    already_enriched: int = 0  # skipped: a successful LLM enrichment is already stored
    pending: int = 0           # needed enrichment before max_rows was applied
    attempted: int = 0         # sent to the LLM by this run
    succeeded: int = 0
    failed: int = 0            # LLM / parse errors: not saved, retried by the next run
    saved: int = 0             # rows confirmed in financial_news_transformed afterwards
    s3_objects: int = 0
    days: List[str] = field(default_factory=list)   # article days whose S3 day file was rebuilt
    errors: Dict[str, int] = field(default_factory=dict)
    provider: Optional[str] = None
    model: Optional[str] = None

    @property
    def deferred(self) -> int:
        return max(self.pending - self.attempted, 0)

    def as_metrics(self) -> Dict[str, float]:
        return {
            "articles_in_window": self.in_window,
            "already_enriched": self.already_enriched,
            "pending": self.pending,
            "attempted": self.attempted,
            "succeeded": self.succeeded,
            "llm_errors": self.failed,
            "saved": self.saved,
            "deferred": self.deferred,
            "s3_objects": self.s3_objects,
        }

    def to_dict(self) -> Dict[str, Any]:
        return {**asdict(self), "deferred": self.deferred}


# ------------------------------------------------------------------------------------------
# S3 helpers
# ------------------------------------------------------------------------------------------

def _upload_article(s3_client, bucket: str, article_id: str, row: pd.Series) -> None:
    value = row.get("datetime")
    try:
        when = pd.to_datetime(value) if not _is_missing(value) else _utcnow()
    except (TypeError, ValueError):
        when = _utcnow()
    key = build_s3_key_news_per_article(article_id, when, agentic=True)
    upload_dataframe_to_s3_key(s3_client, bucket, key, pd.DataFrame([row]))


def _day_frame(
    news: pd.DataFrame,
    days: Sequence[Any],
    article_days: Sequence[Any],
    matches: Sequence[_Match],
    store: AgenticNewsStore,
    llm_columns: Sequence[str],
) -> pd.DataFrame:
    """Raw columns + llm_* columns for every enriched article published on ``days``."""
    wanted = set(days)
    positions = [p for p in range(len(news)) if matches[p].done and article_days[p] in wanted]
    if not positions:
        return pd.DataFrame()
    stored_ids = [matches[p].stored_id for p in positions]
    stored = store.fetch_llm_columns(sorted(set(stored_ids)), list(llm_columns))
    by_id = {_key(record["id"]): record for record in stored.to_dict("records")}
    keep = [sid in by_id for sid in stored_ids]
    positions = [p for p, k in zip(positions, keep) if k]
    stored_ids = [s for s, k in zip(stored_ids, keep) if k]
    frame = news.iloc[positions].copy()
    for column in llm_columns:
        frame[column] = pd.Series([by_id[s].get(column) for s in stored_ids], index=frame.index, dtype=object)
    return frame


# ------------------------------------------------------------------------------------------
# The batch step
# ------------------------------------------------------------------------------------------

def run_agentic_news_etl(
    since: Optional[str] = None,
    until: Optional[str] = None,
    date: Optional[str] = None,
    *,
    max_rows: Optional[int] = None,
    save_every: int = DEFAULT_SAVE_EVERY,
    reprocess: bool = False,
    upload_s3: bool = False,
    s3_per_article: bool = True,
    s3_day_batch: bool = True,
    provider: Optional[str] = None,
    news: Optional[pd.DataFrame] = None,
    store: Optional[AgenticNewsStore] = None,
    client=None,
    s3_client=None,
    bucket: Optional[str] = None,
) -> AgenticNewsResult:
    """
    Enrich the not-yet-enriched news of a window with the LLM and persist the result.

    Args:
        since / until / date: window passed to ``ingest_news`` (inclusive calendar days).
        max_rows: at most this many LLM calls (oldest articles first); ``None`` or ``<= 0`` = no cap.
        save_every: persist after this many rows; ``<= 0`` = once at the end.
        reprocess: enrich again even if a successful enrichment is stored (overwrites llm_* columns).
        upload_s3: also write the per-article CSVs and the day files (``agentic=true/`` paths).
        provider: ``openai`` / ``claude``; default ``LLM_PROVIDER``.
        news, store, client, s3_client, bucket: injection points (tests, notebooks).

    Raises:
        KeyError / ValueError: the LLM provider is unknown or its API key is missing.
        RuntimeError: every LLM call of the run failed.
    """
    from ml.tracking import tracked_run

    result = AgenticNewsResult()
    if news is None:
        from pipelines.etl_cli import ingest_news

        news = ingest_news(date=date, since=since, until=until)
    if news is None or news.empty:
        logger.warning("No news in the requested window; nothing to enrich")
        return result
    news = news.reset_index(drop=True)
    result.in_window = len(news)

    params = {
        "date": date, "since": since, "until": until, "max_rows": max_rows, "save_every": save_every,
        "reprocess": reprocess, "upload_s3": upload_s3, "task": "FinancialMetricsTask",
    }
    owns_store = store is None
    with tracked_run("agentic_transform_news", experiment="etl-news", params=params) as run:
        if store is None:
            store = PostgresAgenticNewsStore()
        try:
            _enrich_window(
                news, result, run, store,
                max_rows=max_rows, save_every=save_every, reprocess=reprocess,
                upload_s3=upload_s3, s3_per_article=s3_per_article, s3_day_batch=s3_day_batch,
                provider=provider, client=client, s3_client=s3_client, bucket=bucket,
            )
        finally:
            run.log_metrics(result.as_metrics())
            if owns_store and store is not None:
                store.close()
    return result


def _enrich_window(
    news: pd.DataFrame,
    result: AgenticNewsResult,
    run,
    store: AgenticNewsStore,
    *,
    max_rows: Optional[int],
    save_every: int,
    reprocess: bool,
    upload_s3: bool,
    s3_per_article: bool,
    s3_day_batch: bool,
    provider: Optional[str],
    client,
    s3_client,
    bucket: Optional[str],
) -> None:
    ids = [_key(v) for v in news["id"]]
    hrefs = [_key(v) for v in news["href"]] if "href" in news.columns else [""] * len(news)
    matches = _match_articles(ids, hrefs, store.existing(ids, hrefs))
    skip = [m.done and not reprocess for m in matches]
    result.already_enriched = sum(skip)

    if "datetime" in news.columns:
        published = pd.to_datetime(news["datetime"], errors="coerce")
    else:
        published = pd.Series(pd.NaT, index=news.index)
    article_days = [None if pd.isna(ts) else ts.date() for ts in published]
    oldest_first = published.sort_values(kind="stable", na_position="last").index
    todo = [int(p) for p in oldest_first if not skip[p]]
    result.pending = len(todo)
    if max_rows is not None and max_rows > 0:
        todo = todo[:max_rows]
    if not todo:
        logger.info(
            "Agentic transform: nothing to do (%d articles in window, all already enriched)",
            result.in_window,
        )
        return

    if client is None:
        client = _llm_client(provider)
    result.provider = getattr(client, "provider_name", None)
    result.model = getattr(client, "model_id", None)
    run.log_params({"provider": result.provider, "model": result.model})

    if upload_s3 and (s3_client is None or not bucket):
        from config.settings import get_settings

        settings = get_settings()
        bucket = bucket or getattr(settings.aws, "news_bucket", None) or settings.aws.default_bucket
        if not bucket:
            logger.warning("No news S3 bucket configured (AWS_NEWS_BUCKET / AWS_DEFAULT_BUCKET); skipping S3 uploads")
            upload_s3 = False
        elif s3_client is None:
            from storage.cloud.CloudStorage import CloudStorageProvider

            s3_client = CloudStorageProvider.AWS().s3_client

    from agents.transforms.agentic_transform import AgenticTextEnricher, FinancialMetricsTask

    enricher = AgenticTextEnricher(client=client, task=FinancialMetricsTask())
    logger.info(
        "Agentic transform: %d in window, %d already enriched, %d pending, enriching %d now (%s / %s)",
        result.in_window, result.already_enriched, result.pending, len(todo), result.provider, result.model,
    )

    step = save_every if save_every and save_every > 0 else len(todo)
    saved_positions: List[int] = []
    llm_columns: List[str] = []
    errors: Counter = Counter()
    for start in range(0, len(todo), step):
        positions = todo[start:start + step]
        enriched = enricher.enrich_dataframe(news.iloc[positions])
        result.attempted += len(positions)

        if "llm_error" in enriched.columns:
            failed = [_has_error(v) for v in enriched["llm_error"]]
            for flag, value in zip(failed, enriched["llm_error"]):
                if flag:
                    errors[str(value).strip()[:200]] += 1
        else:
            failed = [False] * len(enriched)
        result.failed += sum(failed)
        ok = enriched.loc[[not f for f in failed]]
        result.succeeded += len(ok)
        if ok.empty:
            continue
        if not llm_columns:
            llm_columns = [c for c in ok.columns if c.startswith("llm_") and c != "llm_error"]

        is_new = [matches[p].stored_id is None for p in ok.index]
        fresh = ok.loc[is_new]
        stale = ok.loc[[not n for n in is_new]]
        if not fresh.empty:
            store.insert(fresh)
        if not stale.empty:
            store.update_llm_columns(stale, [matches[p].stored_id for p in stale.index])

        # Trust the database, not the call: insert() skips duplicates without raising.
        ok_ids = [ids[p] for p in ok.index]
        ok_hrefs = [hrefs[p] for p in ok.index]
        confirmed = _match_articles(ok_ids, ok_hrefs, store.existing(ok_ids, ok_hrefs))
        for position, match in zip(ok.index, confirmed):
            if not match.done:
                logger.warning("Article %s was enriched but is not stored; it will be retried", ids[position])
                continue
            matches[position] = match
            saved_positions.append(int(position))
            if upload_s3 and s3_per_article:
                _upload_article(s3_client, bucket, ids[position], ok.loc[position])
                result.s3_objects += 1
        result.saved = len(saved_positions)
        logger.info(
            "Agentic transform: %d/%d processed, %d saved, %d failed",
            result.attempted, len(todo), result.saved, result.failed,
        )

    result.errors = dict(errors.most_common(5))
    if result.attempted and not result.succeeded:
        top = next(iter(result.errors), "unknown error")
        raise RuntimeError(f"All {result.attempted} LLM calls failed; most common error: {top}")
    if result.failed:
        logger.warning(
            "Agentic transform: %d of %d articles failed and were not saved (retried next run): %s",
            result.failed, result.attempted, result.errors,
        )

    if upload_s3 and s3_day_batch and saved_positions:
        days = sorted({article_days[p] for p in saved_positions if article_days[p] is not None})
        frame = _day_frame(news, days, article_days, matches, store, llm_columns)
        if not frame.empty:
            upload_news_batches_to_s3(s3_client, bucket, frame, ["day"], agentic=True)
            result.s3_objects += len(days)
            result.days = [d.isoformat() for d in days]
