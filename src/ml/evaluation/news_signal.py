"""
Does news sentiment carry signal? Evaluate it against BTC forward returns.

Data sources
------------
* **News**: the transformed news frame (``sentiment_score`` in [-1, 1], ``sentiment_label``,
  ``datetime`` = publication time). Produced by ``TextTransformationPipeline``.
* **Prices**: the trading-bot archive written by ``microservices-trading-bot/data-collector``:
  ``s3://<TRADES_ARCHIVE_BUCKET>/trades_compacted/book=btc_usd/year=/month=/day=/*.parquet``
  (columns ``tid, price, amount, maker_side, exchange_ts, received_at``). The 7-day RDS hot
  store is intentionally *not* used — the Parquet archive is the durable dataset.

Method
------
1. Resample trades to 1-minute close bars (last trade price, forward-filled).
2. For each article at time *t*, take the first bar at or after *t* as the entry price and the
   bar at *t + horizon* as the exit price -> ``fwd_ret_<h>`` (simple return).
3. Per horizon: Spearman information coefficient between ``sentiment_score`` and the forward
   return, hit rate (sign agreement for non-neutral articles), mean return per sentiment
   bucket, and coverage (share of articles with a price available).

The pure functions (``to_bars``, ``forward_returns``, ``evaluate_signal``) are side-effect
free and unit-tested; ``run_news_signal_evaluation`` wires them to Postgres/S3/MLflow.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Dict, Iterable, List, Optional, Sequence

import numpy as np
import pandas as pd

from core.logging import get_logger

logger = get_logger(__name__)

DEFAULT_ARCHIVE_BUCKET_ENV = "TRADES_ARCHIVE_BUCKET"
DEFAULT_ARCHIVE_PREFIX = "trades_compacted"
DEFAULT_BOOK = "btc_usd"
DEFAULT_HORIZONS = ("1h", "4h", "24h")
NEUTRAL_BAND = 0.05  # |score| below this counts as neutral for the hit rate


# ------------------------------------------------------------------------------------------
# Market data
# ------------------------------------------------------------------------------------------

def parse_horizon(text: str) -> pd.Timedelta:
    """'1h' -> 1 hour, '30m' -> 30 minutes, '24h'/'1d' -> 1 day."""
    m = re.fullmatch(r"\s*(\d+)\s*([mhd])\s*", str(text).lower())
    if not m:
        raise ValueError(f"Invalid horizon {text!r}; use e.g. 30m, 1h, 24h, 1d")
    value, unit = int(m.group(1)), m.group(2)
    return pd.Timedelta(**{{"m": "minutes", "h": "hours", "d": "days"}[unit]: value})


def archive_bucket(explicit: Optional[str] = None) -> str:
    bucket = (explicit or os.getenv(DEFAULT_ARCHIVE_BUCKET_ENV, "")).strip()
    if not bucket:
        raise RuntimeError(
            f"No trades archive bucket configured; pass --archive-bucket or set {DEFAULT_ARCHIVE_BUCKET_ENV}"
        )
    return bucket


def load_trades(
    bucket: str,
    book: str,
    start: datetime,
    end: datetime,
    *,
    prefix: str = DEFAULT_ARCHIVE_PREFIX,
    region: Optional[str] = None,
) -> pd.DataFrame:
    """
    Read trades for ``[start, end]`` (UTC, inclusive days) from the Hive-partitioned Parquet
    archive. Only the day partitions in range are touched; ``_manifest.json`` files are ignored.
    """
    import pyarrow.compute as pc
    import pyarrow.dataset as ds
    from pyarrow import fs

    s3 = fs.S3FileSystem(region=region or os.getenv("AWS_DEFAULT_REGION") or "us-east-1")
    root = f"{bucket}/{prefix}/book={book}"
    logger.info("Reading trades from s3://%s (%s -> %s)", root, start.date(), end.date())

    dataset = ds.dataset(root, filesystem=s3, format="parquet", partitioning="hive")
    # year/month/day are hive partition columns (int-typed by inference)
    day_keys = pd.date_range(start.date(), end.date(), freq="D")
    expr = None
    for day in day_keys:
        part = (pc.field("year") == day.year) & (pc.field("month") == day.month) & (pc.field("day") == day.day)
        expr = part if expr is None else (expr | part)
    table = dataset.to_table(filter=expr, columns=["tid", "price", "amount", "exchange_ts"])
    df = table.to_pandas()
    if df.empty:
        logger.warning("No trades found for %s in %s..%s", book, start.date(), end.date())
        return df
    df["exchange_ts"] = pd.to_datetime(df["exchange_ts"], utc=True)
    df = df.sort_values("exchange_ts").drop_duplicates("tid")
    logger.info("Loaded %d trades for %s", len(df), book)
    return df


def to_bars(trades: pd.DataFrame, freq: str = "1min") -> pd.Series:
    """Close-price bars (last trade per bucket, forward-filled across empty buckets)."""
    if trades is None or trades.empty:
        return pd.Series(dtype="float64", name="close")
    ts = pd.to_datetime(trades["exchange_ts"], utc=True)
    px = pd.Series(trades["price"].astype(float).values, index=ts).sort_index()
    bars = px.resample(freq).last().ffill()
    bars.name = "close"
    return bars


# ------------------------------------------------------------------------------------------
# Forward returns + metrics (pure)
# ------------------------------------------------------------------------------------------

def forward_returns(
    bars: pd.Series,
    event_times: Iterable,
    horizons: Sequence[str] = DEFAULT_HORIZONS,
) -> pd.DataFrame:
    """
    For each event time return ``entry_time, entry_price, fwd_ret_<h>...``.

    Entry = first bar at/after the event; exit = first bar at/after event + horizon. Rows whose
    entry or exit falls outside the bar range get NaN.
    """
    times = pd.to_datetime(pd.Series(list(event_times)), utc=True, errors="coerce")
    out = pd.DataFrame({"event_time": times})
    if bars.empty or times.dropna().empty:
        out["entry_time"] = pd.NaT
        out["entry_price"] = np.nan
        for h in horizons:
            out[f"fwd_ret_{h}"] = np.nan
        return out

    bar_index = bars.index
    if getattr(bar_index, "tz", None) is None:
        bar_index = bar_index.tz_localize("UTC")
    # Compare as naive-UTC datetime64[ns] numpy arrays (searchsorted rejects mixed tz-awareness)
    bar_naive = bar_index.tz_convert("UTC").tz_localize(None).values.astype("datetime64[ns]")
    bar_values = bars.values.astype(float)

    def price_at_or_after(ts: pd.Series) -> tuple[np.ndarray, np.ndarray]:
        ts_naive = ts.dt.tz_convert("UTC").dt.tz_localize(None).values.astype("datetime64[ns]")
        has_time = ~np.isnat(ts_naive)
        lookup = np.where(has_time, ts_naive, bar_naive[-1])  # placeholder for NaT rows
        pos = np.searchsorted(bar_naive, lookup, side="left")
        valid = has_time & (pos < len(bar_naive))
        safe_pos = np.clip(pos, 0, len(bar_naive) - 1)
        prices = np.where(valid, bar_values[safe_pos], np.nan)
        at = np.where(valid, bar_naive[safe_pos], np.datetime64("NaT"))
        return prices, at

    entry_price, entry_time = price_at_or_after(times)
    out["entry_time"] = pd.to_datetime(entry_time, utc=True)
    out["entry_price"] = entry_price
    for h in horizons:
        exit_price, _ = price_at_or_after(times + parse_horizon(h))
        out[f"fwd_ret_{h}"] = exit_price / entry_price - 1.0
    return out


@dataclass
class HorizonMetrics:
    horizon: str
    n: int
    ic_spearman: float = float("nan")
    ic_pvalue: float = float("nan")
    hit_rate: float = float("nan")
    hit_rate_n: int = 0
    mean_ret_positive: float = float("nan")
    mean_ret_negative: float = float("nan")
    mean_ret_neutral: float = float("nan")
    long_short_spread: float = float("nan")

    def as_metrics(self) -> Dict[str, float]:
        p = f"{self.horizon}_"
        return {
            p + "n": self.n,
            p + "ic_spearman": self.ic_spearman,
            p + "ic_pvalue": self.ic_pvalue,
            p + "hit_rate": self.hit_rate,
            p + "hit_rate_n": self.hit_rate_n,
            p + "mean_ret_positive": self.mean_ret_positive,
            p + "mean_ret_negative": self.mean_ret_negative,
            p + "mean_ret_neutral": self.mean_ret_neutral,
            p + "long_short_spread": self.long_short_spread,
        }


@dataclass
class SignalEvaluation:
    articles: int
    priced: int
    horizons: List[HorizonMetrics] = field(default_factory=list)
    table: Optional[pd.DataFrame] = None

    @property
    def coverage(self) -> float:
        return self.priced / self.articles if self.articles else float("nan")

    def as_metrics(self) -> Dict[str, float]:
        metrics: Dict[str, float] = {"articles": self.articles, "priced": self.priced, "coverage": self.coverage}
        for h in self.horizons:
            metrics.update(h.as_metrics())
        return metrics


def _spearman(x: pd.Series, y: pd.Series) -> tuple[float, float]:
    mask = x.notna() & y.notna()
    if mask.sum() < 3 or x[mask].nunique() < 2 or y[mask].nunique() < 2:
        return float("nan"), float("nan")
    try:
        from scipy.stats import spearmanr

        rho, p = spearmanr(x[mask], y[mask])
        return float(rho), float(p)
    except ImportError:  # pragma: no cover
        rho = x[mask].rank().corr(y[mask].rank())
        return float(rho), float("nan")


def evaluate_signal(
    news: pd.DataFrame,
    bars: pd.Series,
    *,
    horizons: Sequence[str] = DEFAULT_HORIZONS,
    score_col: str = "sentiment_score",
    time_col: str = "datetime",
    neutral_band: float = NEUTRAL_BAND,
) -> SignalEvaluation:
    """Join articles with forward returns and compute per-horizon signal metrics."""
    if news is None or news.empty:
        return SignalEvaluation(articles=0, priced=0)
    if score_col not in news.columns or time_col not in news.columns:
        raise ValueError(f"news frame needs columns {score_col!r} and {time_col!r}")

    scores = pd.to_numeric(news[score_col], errors="coerce").reset_index(drop=True)
    fr = forward_returns(bars, news[time_col], horizons)
    table = pd.concat(
        [news.reset_index(drop=True)[[c for c in ("id", "headline", "source", time_col, "sentiment_label") if c in news.columns]],
         scores.rename(score_col), fr.drop(columns=["event_time"])],
        axis=1,
    )
    priced = int(table["entry_price"].notna().sum())
    result = SignalEvaluation(articles=len(table), priced=priced, table=table)

    bucket = pd.Series(
        np.where(scores > neutral_band, "positive", np.where(scores < -neutral_band, "negative", "neutral")),
        index=scores.index,
    )
    for h in horizons:
        ret = table[f"fwd_ret_{h}"]
        hm = HorizonMetrics(horizon=h, n=int(ret.notna().sum()))
        hm.ic_spearman, hm.ic_pvalue = _spearman(scores, ret)
        directional = (bucket != "neutral") & ret.notna() & (ret != 0)
        hm.hit_rate_n = int(directional.sum())
        if hm.hit_rate_n:
            hm.hit_rate = float((np.sign(scores[directional]) == np.sign(ret[directional])).mean())
        for name in ("positive", "negative", "neutral"):
            sel = (bucket == name) & ret.notna()
            if sel.any():
                setattr(hm, f"mean_ret_{name}", float(ret[sel].mean()))
        if not np.isnan(hm.mean_ret_positive) and not np.isnan(hm.mean_ret_negative):
            hm.long_short_spread = hm.mean_ret_positive - hm.mean_ret_negative
        result.horizons.append(hm)
    return result


# ------------------------------------------------------------------------------------------
# End-to-end runner (Postgres news -> transform per backend -> S3 prices -> MLflow)
# ------------------------------------------------------------------------------------------

def _backend_spec(spec: str) -> tuple[str, Optional[str]]:
    """'vader' -> ('vader', None); 'transformers:finbert-tone' / 'models:/x@y' -> transformers."""
    spec = spec.strip()
    if spec in ("vader", "textblob", "transformers"):
        return spec, None
    if spec.startswith("transformers:"):
        return "transformers", spec.split(":", 1)[1]
    # bare model id / alias / MLflow URI -> transformers backend
    return "transformers", spec


def run_news_signal_evaluation(
    *,
    since: str,
    until: str,
    backends: Sequence[str] = ("vader",),
    book: str = DEFAULT_BOOK,
    horizons: Sequence[str] = DEFAULT_HORIZONS,
    archive_bucket_name: Optional[str] = None,
    archive_prefix: str = DEFAULT_ARCHIVE_PREFIX,
    news: Optional[pd.DataFrame] = None,
    experiment: str = "news-signal-eval",
) -> Dict[str, SignalEvaluation]:
    """
    Evaluate one or more sentiment backends over the news published in ``[since, until]``.

    Each backend produces one MLflow run (experiment ``news-signal-eval``) with the metrics
    from :func:`evaluate_signal` and the joined per-article table as an artifact. Returns the
    evaluations keyed by backend spec.
    """
    from ml.tracking import tracked_run
    from transform.news.text_transformers import TextTransformationPipeline

    start = pd.to_datetime(since).to_pydatetime()
    end = pd.to_datetime(until).to_pydatetime()
    max_h = max(parse_horizon(h) for h in horizons)
    price_end = end + timedelta(days=1) + max_h  # exits can fall after the news window

    if news is None:
        from pipelines.etl_cli import ingest_news

        news = ingest_news(since=since, until=until)
    if news is None or news.empty:
        logger.warning("No news in %s..%s; nothing to evaluate", since, until)
        return {}

    bucket = archive_bucket(archive_bucket_name)
    trades = load_trades(bucket, book, start, price_end, prefix=archive_prefix)
    bars = to_bars(trades)
    logger.info("%d price bars for %s (%s -> %s)", len(bars), book, start.date(), price_end.date())

    results: Dict[str, SignalEvaluation] = {}
    for spec in backends:
        backend, model = _backend_spec(spec)
        params = {
            "since": since, "until": until, "book": book, "horizons": list(horizons),
            "backend": backend, "model": model, "articles_in": len(news), "archive_bucket": bucket,
        }
        with tracked_run(f"news-signal-{spec.replace('/', '-').replace(':', '-')}", experiment=experiment, params=params) as run:
            pipeline = TextTransformationPipeline(sentiment_backend=backend, sentiment_model=model, extract_tickers=False)
            run.log_params({"model_uri": pipeline.sentiment_model_uri})
            transformed = pipeline.transform(news)
            evaluation = evaluate_signal(transformed, bars, horizons=horizons)
            run.log_metrics(evaluation.as_metrics())
            if evaluation.table is not None:
                run.log_dataframe(evaluation.table, "news_forward_returns.csv")
            results[spec] = evaluation
            logger.info("[%s] %s", spec, {k: round(v, 4) for k, v in evaluation.as_metrics().items() if isinstance(v, float)})
    return results
