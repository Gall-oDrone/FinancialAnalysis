"""Pure-function tests for ml.evaluation.news_signal (no S3 / MLflow needed)."""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

SRC = Path(__file__).resolve().parents[2] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ml.evaluation import news_signal as ns  # noqa: E402


def _linear_bars(start="2026-01-01 00:00", minutes=24 * 60 * 3, start_price=100.0, step=0.01):
    """Price rises `step` per minute -> every forward return is positive and known."""
    idx = pd.date_range(start, periods=minutes, freq="1min", tz="UTC")
    return pd.Series(start_price + step * np.arange(minutes), index=idx, name="close")


def test_parse_horizon():
    assert ns.parse_horizon("30m") == pd.Timedelta(minutes=30)
    assert ns.parse_horizon("4h") == pd.Timedelta(hours=4)
    assert ns.parse_horizon("1d") == pd.Timedelta(days=1)
    with pytest.raises(ValueError):
        ns.parse_horizon("fortnight")


def test_to_bars_resamples_last_price_and_ffills():
    trades = pd.DataFrame(
        {
            "exchange_ts": pd.to_datetime(
                ["2026-01-01 00:00:10", "2026-01-01 00:00:50", "2026-01-01 00:03:05"], utc=True
            ),
            "price": [100.0, 101.0, 105.0],
        }
    )
    bars = ns.to_bars(trades)
    assert list(bars.index.strftime("%H:%M")) == ["00:00", "00:01", "00:02", "00:03"]
    assert bars.tolist() == [101.0, 101.0, 101.0, 105.0]  # last trade in bucket, then ffill
    assert ns.to_bars(pd.DataFrame()).empty


def test_forward_returns_entry_and_exit():
    bars = _linear_bars()
    events = ["2026-01-01 01:00:30", "2026-01-03 22:30:00", None]  # 2nd: 1h exit exists, 24h does not
    fr = ns.forward_returns(bars, events, horizons=["1h", "24h"])
    # entry = first bar >= event (01:01), exit 1h later (02:01): +60 steps of 0.01 on 100.61
    assert fr.loc[0, "entry_time"] == pd.Timestamp("2026-01-01 01:01", tz="UTC")
    entry = 100 + 0.01 * 61
    assert fr.loc[0, "fwd_ret_1h"] == pytest.approx((entry + 0.6) / entry - 1)
    assert fr.loc[0, "fwd_ret_24h"] == pytest.approx((entry + 14.4) / entry - 1)
    assert not np.isnan(fr.loc[1, "fwd_ret_1h"])
    assert np.isnan(fr.loc[1, "fwd_ret_24h"])  # beyond the end of the bars
    assert np.isnan(fr.loc[2, "entry_price"])  # unparseable timestamp


def test_forward_returns_with_empty_bars():
    fr = ns.forward_returns(pd.Series(dtype=float), ["2026-01-01"], horizons=["1h"])
    assert fr["fwd_ret_1h"].isna().all()


def test_evaluate_signal_perfect_positive_signal():
    bars = _linear_bars()  # always up
    news = pd.DataFrame(
        {
            "id": range(6),
            "headline": ["h"] * 6,
            "datetime": pd.date_range("2026-01-01 00:00", periods=6, freq="2h", tz="UTC"),
            "sentiment_score": [0.9, 0.5, 0.2, -0.2, -0.5, -0.9],
            "sentiment_label": ["positive"] * 3 + ["negative"] * 3,
        }
    )
    ev = ns.evaluate_signal(news, bars, horizons=["1h"])
    assert ev.articles == 6 and ev.priced == 6 and ev.coverage == 1.0
    h = ev.horizons[0]
    assert h.n == 6
    # prices only go up -> positives are right, negatives are wrong -> hit rate 0.5
    assert h.hit_rate == pytest.approx(0.5)
    assert h.hit_rate_n == 6
    assert h.mean_ret_positive > 0 and h.mean_ret_negative > 0
    assert np.isnan(h.mean_ret_neutral)
    # linear ramp: later events have slightly smaller % returns -> IC against a decreasing
    # score ordering is positive (score and return both decrease with time)
    assert h.ic_spearman == pytest.approx(1.0)
    metrics = ev.as_metrics()
    assert metrics["1h_hit_rate"] == pytest.approx(0.5)
    assert metrics["coverage"] == 1.0


def test_evaluate_signal_handles_empty_and_missing_columns():
    assert ns.evaluate_signal(pd.DataFrame(), pd.Series(dtype=float)).articles == 0
    with pytest.raises(ValueError):
        ns.evaluate_signal(pd.DataFrame({"x": [1]}), pd.Series(dtype=float))


def test_backend_spec_parsing():
    assert ns._backend_spec("vader") == ("vader", None)
    assert ns._backend_spec("transformers") == ("transformers", None)
    assert ns._backend_spec("transformers:finbert-tone") == ("transformers", "finbert-tone")
    assert ns._backend_spec("models:/news-sentiment@champion") == ("transformers", "models:/news-sentiment@champion")


# ------------------------------------------------------------------------------------------
# llm backend: scores stored by the agentic transform (no LLM call, no model download)
# ------------------------------------------------------------------------------------------

def test_backend_spec_parsing_for_the_llm_backend():
    assert ns._backend_spec("llm") == ("llm", None)
    assert ns._backend_spec(" llm:forward_sentiment ") == ("llm", "forward_sentiment")
    assert ns._backend_spec("llm:") == ("llm", None)
    # a model id that merely starts with "llm" is still a transformers model
    assert ns._backend_spec("llm-org/some-model") == ("transformers", "llm-org/some-model")


def test_llm_score_column_accepts_short_names_and_rejects_unknown_ones():
    assert ns.llm_score_column(None) == "llm_overall_sentiment"
    assert ns.llm_score_column("forward_sentiment") == "llm_forward_sentiment"
    assert ns.llm_score_column("llm_risk_score") == "llm_risk_score"
    with pytest.raises(ValueError, match="Unknown LLM score column"):
        ns.llm_score_column("headline; drop table")


def _news(n=6):
    return pd.DataFrame(
        {
            "id": range(1, n + 1),
            "headline": [f"h{i}" for i in range(1, n + 1)],
            "datetime": pd.date_range("2026-01-01 00:00", periods=n, freq="2h", tz="UTC"),
        }
    )


def test_attach_llm_scores_keeps_only_articles_with_a_numeric_score():
    scores = pd.DataFrame(
        {
            "id": ["1", "2", "3", "99"],  # ids are VARCHAR in financial_news_transformed
            "llm_overall_sentiment": [0.9, None, -0.4, 0.1],
            "llm_sentiment_label": ["positive", None, "negative", "neutral"],
        }
    )
    out = ns.attach_llm_scores(_news(), scores)
    assert out["id"].tolist() == [1, 3]  # 2 has no score, 4-6 were never enriched, 99 is not in the window
    assert out["llm_overall_sentiment"].tolist() == [0.9, -0.4]
    assert out["sentiment_label"].tolist() == ["positive", "negative"]
    assert ns.attach_llm_scores(_news(), pd.DataFrame()).empty
    assert ns.attach_llm_scores(_news(), None).empty


def _patch_prices(monkeypatch):
    bars = _linear_bars()  # always up
    trades = pd.DataFrame({"exchange_ts": bars.index, "price": bars.to_numpy()})
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    monkeypatch.setattr(ns, "archive_bucket", lambda explicit=None: "unit-test-archive")
    monkeypatch.setattr(ns, "load_trades", lambda *args, **kwargs: trades)


def test_llm_backend_evaluates_the_stored_scores(monkeypatch):
    _patch_prices(monkeypatch)
    scores = pd.DataFrame(
        {
            "id": ["1", "2", "3", "4"],
            "llm_overall_sentiment": [0.9, 0.5, -0.5, -0.9],
            "llm_sentiment_label": ["positive", "positive", "negative", "negative"],
        }
    )
    results = ns.run_news_signal_evaluation(
        since="2026-01-01", until="2026-01-01", backends=["llm"], horizons=["1h"],
        news=_news(), llm_scores=scores,
    )
    ev = results["llm"]
    assert ev.articles == 4 and ev.priced == 4  # the two articles without an LLM score are left out
    h = ev.horizons[0]
    assert h.hit_rate_n == 4
    assert h.hit_rate == pytest.approx(0.5)  # prices only rise: positives right, negatives wrong
    assert np.isnan(h.mean_ret_neutral)  # unscored articles did not leak into the neutral bucket
    assert list(ev.table["sentiment_label"]) == ["positive", "positive", "negative", "negative"]
    assert "llm_overall_sentiment" in ev.table.columns


def test_llm_backend_without_stored_scores_is_reported_not_failed(monkeypatch):
    _patch_prices(monkeypatch)
    results = ns.run_news_signal_evaluation(
        since="2026-01-01", until="2026-01-01", backends=["llm"], horizons=["1h"],
        news=_news(), llm_scores=pd.DataFrame(),
    )
    assert results["llm"].articles == 0


def test_llm_backend_survives_an_unreadable_store(monkeypatch):
    _patch_prices(monkeypatch)

    def broken(*args, **kwargs):
        raise ConnectionError("postgres is down")

    monkeypatch.setattr(ns, "load_llm_scores", broken)
    results = ns.run_news_signal_evaluation(
        since="2026-01-01", until="2026-01-01", backends=["llm"], horizons=["1h"], news=_news(),
    )
    assert results["llm"].articles == 0


def test_load_llm_scores_needs_no_database_for_an_empty_id_list():
    out = ns.load_llm_scores([], "forward_sentiment")
    assert list(out.columns) == ["id", "llm_forward_sentiment", "llm_sentiment_label"]
    assert out.empty
