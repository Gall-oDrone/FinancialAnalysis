"""Registry URI resolution + sentiment label normalisation (no model downloads)."""

import sys
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ml import registry  # noqa: E402


def test_is_mlflow_model_uri():
    assert registry.is_mlflow_model_uri("models:/news-sentiment@champion")
    assert registry.is_mlflow_model_uri("runs:/abc/model")
    assert not registry.is_mlflow_model_uri("ProsusAI/finbert")
    assert not registry.is_mlflow_model_uri(None)


def test_resolve_sentiment_model_precedence(monkeypatch):
    monkeypatch.delenv("ML_SENTIMENT_MODEL_PATH", raising=False)
    assert registry.resolve_sentiment_model() == "ProsusAI/finbert"
    assert registry.resolve_sentiment_model("finbert-tone") == "yiyanghkust/finbert-tone"
    monkeypatch.setenv("ML_SENTIMENT_MODEL_PATH", "models:/news-sentiment@champion")
    assert registry.resolve_sentiment_model() == "models:/news-sentiment@champion"
    assert registry.resolve_sentiment_model("cardiffnlp/x") == "cardiffnlp/x"  # explicit wins


def test_sentiment_label_normalisation():
    pytest.importorskip("nltk")
    from transform.news.text_transformers import _normalize_sentiment_label

    assert _normalize_sentiment_label("Positive") == "positive"
    assert _normalize_sentiment_label("NEGATIVE") == "negative"
    assert _normalize_sentiment_label("LABEL_1") == "neutral"
    assert _normalize_sentiment_label("LABEL_2") == "positive"
    assert _normalize_sentiment_label("weird") == "neutral"
