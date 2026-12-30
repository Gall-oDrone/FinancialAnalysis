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
