"""
Tests for pipelines.agentic_news.run_agentic_news_etl: the LLM (agentic) news enrichment as a
repeatable batch step (CLI ``transform-news-agentic``, Airflow task ``agentic_transform_news``).

Everything external is faked - the LLM client, the Postgres store and S3 - so the tests cost
nothing and need no network.
"""

import io
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from agents.base import LLMResponse  # noqa: E402
from pipelines import agentic_news as an  # noqa: E402

LLM_JSON = {
    "ticker": "BTC", "event_type": "other", "overall_sentiment": 0.4, "forward_sentiment": 0.2,
    "surprise_score": 0.0, "risk_score": -0.1, "uncertainty_score": 0.1, "impact_strength": 0.3,
    "immediacy": 0.5, "impact_horizon": None, "confidence": 0.8, "novelty_score": 0.1,
    "sentiment_label": "positive", "impact_level": "low", "signal": "bullish", "actionable": False,
    "sectors": [], "entities": ["Bitcoin"], "key_facts": ["BTC rose"],
}


@pytest.fixture(autouse=True)
def _no_tracking(monkeypatch):
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)


class FakeClient:
    """LLM client that answers with a fixed JSON and fails for chosen headlines."""

    provider_name = "fake"
    model_id = "fake-model"

    def __init__(self, fail_headlines=()):
        self.fail_headlines = set(fail_headlines)
        self.prompts = []

    def complete(self, messages, **kwargs):
        prompt = messages[-1].content
        self.prompts.append(prompt)
        if any(h in prompt for h in self.fail_headlines):
            raise RuntimeError("rate limited")
        return LLMResponse(content=json.dumps(LLM_JSON), model=self.model_id)

    def sent(self, headlines):
        """Which of ``headlines`` were sent to the LLM, in call order."""
        return [h for p in self.prompts for h in headlines if h in p]


class MemoryStore(an.AgenticNewsStore):
    """In-memory stand-in for financial_news_transformed with the Postgres semantics."""

    def __init__(self, rows=(), drop_ids=()):
        self.rows = {str(r["id"]): dict(r) for r in rows}
        self.drop_ids = set(drop_ids)  # insert() silently skips these, like ON CONFLICT DO NOTHING
        self.insert_calls = 0
        self.update_calls = 0
        self.closed = False

    def existing(self, ids, hrefs):
        ids, hrefs = set(ids), {h for h in hrefs if h}
        return [
            {"id": r["id"], "href": r.get("href"), "agentic_enabled": r.get("agentic_enabled", False),
             "llm_error": r.get("llm_error")}
            for r in self.rows.values() if r["id"] in ids or r.get("href") in hrefs
        ]

    def insert(self, enriched):
        self.insert_calls += 1
        known_hrefs = {r.get("href") for r in self.rows.values()}
        for _, row in enriched.iterrows():
            rid = str(row["id"])
            if rid in self.rows or rid in self.drop_ids or row.get("href") in known_hrefs:
                continue
            stored = {"id": rid, "href": row.get("href"), "agentic_enabled": True}
            stored.update({c: row[c] for c in an.LLM_COLUMNS if c in row.index})
            self.rows[rid] = stored

    def update_llm_columns(self, enriched, target_ids):
        self.update_calls += 1
        for (_, row), target in zip(enriched.iterrows(), target_ids):
            for column in an.LLM_COLUMNS:
                if column in row.index or column == "llm_error":
                    self.rows[target][column] = row[column] if column in row.index else None
            self.rows[target]["agentic_enabled"] = True

    def fetch_llm_columns(self, ids, columns):
        records = [
            {"id": i, **{c: self.rows[i].get(c) for c in columns}}
            for i in ids
            if i in self.rows and self.rows[i].get("agentic_enabled") and not self.rows[i].get("llm_error")
        ]
        return pd.DataFrame(records, columns=["id", *columns])

    def close(self):
        self.closed = True


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, ContentType=None):
        self.objects[Key] = Body


def make_news(*articles):
    """articles: (id, headline, 'YYYY-MM-DD HH:MM') or (id, headline, when, href)."""
    rows = []
    for article in articles:
        aid, headline, when = article[:3]
        href = article[3] if len(article) > 3 else f"https://example.com/{aid}"
        rows.append({
            "id": aid, "source": "Yahoo Finance", "headline": headline, "href": href,
            "summary": "summary", "content": f"Full text of {headline}.", "datetime": pd.Timestamp(when),
        })
    return pd.DataFrame(rows)


def done_row(aid, href=None, **extra):
    row = {"id": str(aid), "href": href or f"https://example.com/{aid}", "agentic_enabled": True, "llm_error": None}
    row.update(extra)
    return row


HEADLINES = ["Alpha news", "Bravo news", "Charlie news", "Delta news", "Echo news"]
FIVE = make_news(
    (3, "Charlie news", "2026-12-28 12:00"),
    (1, "Alpha news", "2026-12-28 08:00"),
    (5, "Echo news", "2026-12-29 09:00"),
    (2, "Bravo news", "2026-12-28 10:00"),
    (4, "Delta news", "2026-12-29 07:00"),
)


def test_enriches_only_what_is_missing_oldest_first_and_respects_the_cap():
    store = MemoryStore([done_row(2)])
    client = FakeClient()

    result = an.run_agentic_news_etl(news=FIVE, store=store, client=client, max_rows=2)

    assert client.sent(HEADLINES) == ["Alpha news", "Charlie news"]  # Bravo is done; oldest two of the rest
    assert (result.in_window, result.already_enriched, result.pending) == (5, 1, 4)
    assert (result.attempted, result.succeeded, result.failed, result.saved) == (2, 2, 0, 2)
    assert result.deferred == 2
    assert (result.provider, result.model) == ("fake", "fake-model")
    assert store.rows["1"]["llm_overall_sentiment"] == 0.4
    assert store.rows["1"]["agentic_enabled"] is True
    assert set(store.rows) == {"1", "2", "3"}
    assert store.closed is False  # an injected store stays open for its owner


def test_running_again_calls_the_llm_for_nothing():
    store = MemoryStore()
    an.run_agentic_news_etl(news=FIVE, store=store, client=FakeClient())

    again = FakeClient()
    result = an.run_agentic_news_etl(news=FIVE, store=store, client=again)

    assert again.prompts == []
    assert (result.already_enriched, result.pending, result.attempted, result.saved) == (5, 0, 0, 0)


def test_zero_or_missing_cap_means_no_cap():
    for cap in (None, 0):
        client = FakeClient()
        result = an.run_agentic_news_etl(news=FIVE, store=MemoryStore(), client=client, max_rows=cap)
        assert result.attempted == 5


def test_results_are_saved_every_n_rows():
    store = MemoryStore()
    an.run_agentic_news_etl(news=FIVE, store=store, client=FakeClient(), save_every=2)
    assert store.insert_calls == 3  # 2 + 2 + 1
    assert len(store.rows) == 5

    once = MemoryStore()
    an.run_agentic_news_etl(news=FIVE, store=once, client=FakeClient(), save_every=0)
    assert once.insert_calls == 1


def test_failed_articles_are_not_saved_and_are_retried_by_the_next_run():
    store = MemoryStore()
    result = an.run_agentic_news_etl(news=FIVE, store=store, client=FakeClient(fail_headlines=["Delta news"]))

    assert (result.attempted, result.succeeded, result.failed, result.saved) == (5, 4, 1, 4)
    assert result.errors == {"rate limited": 1}
    assert "4" not in store.rows

    retry = FakeClient()
    result = an.run_agentic_news_etl(news=FIVE, store=store, client=retry)
    assert retry.sent(HEADLINES) == ["Delta news"]
    assert (result.already_enriched, result.saved) == (4, 1)
    assert store.rows["4"]["llm_sentiment_label"] == "positive"


def test_a_run_in_which_every_call_fails_raises():
    store = MemoryStore()
    with pytest.raises(RuntimeError, match="All 5 LLM calls failed.*rate limited"):
        an.run_agentic_news_etl(news=FIVE, store=store, client=FakeClient(fail_headlines=HEADLINES))
    assert store.rows == {}


def test_rows_stored_without_a_successful_enrichment_are_updated_in_place():
    news = make_news((1, "Alpha news", "2026-12-28 08:00"), (2, "Bravo news", "2026-12-28 10:00"))
    store = MemoryStore([
        # written by the VADER path: NLP columns, no LLM enrichment
        {"id": "1", "href": "https://example.com/1", "agentic_enabled": False, "sentiment_label": "negative"},
        # an earlier LLM attempt that failed and was saved by the notebook
        {"id": "2", "href": "https://example.com/2", "agentic_enabled": True, "llm_error": "timeout"},
    ])

    result = an.run_agentic_news_etl(news=news, store=store, client=FakeClient())

    assert (result.already_enriched, result.attempted, result.saved) == (0, 2, 2)
    assert (store.insert_calls, store.update_calls) == (0, 1)
    assert store.rows["1"]["agentic_enabled"] is True
    assert store.rows["1"]["sentiment_label"] == "negative"  # NLP column untouched
    assert store.rows["1"]["llm_overall_sentiment"] == 0.4
    assert store.rows["2"]["llm_error"] is None
    assert store.rows["2"]["llm_signal"] == "bullish"


def test_reprocess_enriches_again_and_overwrites():
    news = make_news((1, "Alpha news", "2026-12-28 08:00"))
    store = MemoryStore([done_row(1, llm_overall_sentiment=-0.9)])

    skipped = an.run_agentic_news_etl(news=news, store=store, client=FakeClient())
    assert skipped.attempted == 0 and store.rows["1"]["llm_overall_sentiment"] == -0.9

    result = an.run_agentic_news_etl(news=news, store=store, client=FakeClient(), reprocess=True)
    assert (result.already_enriched, result.attempted, result.saved) == (0, 1, 1)
    assert store.rows["1"]["llm_overall_sentiment"] == 0.4


def test_an_article_already_stored_under_the_same_href_counts_as_enriched():
    news = make_news((7, "Alpha news", "2026-12-28 08:00", "https://example.com/same-story"))
    store = MemoryStore([done_row(99, href="https://example.com/same-story")])
    client = FakeClient()

    result = an.run_agentic_news_etl(news=news, store=store, client=client)

    assert client.prompts == []
    assert result.already_enriched == 1


def test_only_rows_found_in_the_store_afterwards_count_as_saved():
    store = MemoryStore(drop_ids={"3"})  # the insert of article 3 is silently skipped
    s3 = FakeS3()

    result = an.run_agentic_news_etl(
        news=FIVE, store=store, client=FakeClient(), upload_s3=True, s3_client=s3, bucket="bucket",
    )

    assert (result.succeeded, result.saved) == (5, 4)
    assert not any(key.endswith("/3.csv") for key in s3.objects)


def test_s3_gets_one_file_per_article_and_complete_day_files():
    # Article 1 was enriched by an earlier run; this run enriches 2 (same day) and 4 (next day).
    news = make_news(
        (1, "Alpha news", "2026-12-28 08:00"),
        (2, "Bravo news", "2026-12-28 10:15:30"),
        (4, "Delta news", "2026-12-29 07:00"),
    )
    store = MemoryStore([done_row(1, llm_overall_sentiment=-0.5, llm_sentiment_label="negative")])
    s3 = FakeS3()

    result = an.run_agentic_news_etl(
        news=news, store=store, client=FakeClient(), upload_s3=True, s3_client=s3, bucket="bucket",
    )

    per_article = sorted(k for k in s3.objects if k.startswith("news/crypto/"))
    assert per_article == [
        "news/crypto/agentic=true/year=2026/month=12/day=28/hour=10/minute=15/second=30/format=csv/2.csv",
        "news/crypto/agentic=true/year=2026/month=12/day=29/hour=07/minute=00/second=00/format=csv/4.csv",
    ]
    day_28 = "news/transformed/crypto/agentic=true/year=2026/month=12/day=28/format=csv/news_transformed_y2026_m12_d28.csv"
    day_29 = "news/transformed/crypto/agentic=true/year=2026/month=12/day=29/format=csv/news_transformed_y2026_m12_d29.csv"
    assert sorted(k for k in s3.objects if k.startswith("news/transformed/")) == [day_28, day_29]

    whole_day = pd.read_csv(io.StringIO(s3.objects[day_28]))
    assert sorted(whole_day["id"]) == [1, 2]  # the earlier article is still in the day file
    scores = dict(zip(whole_day["id"], whole_day["llm_overall_sentiment"]))
    assert scores == {1: -0.5, 2: 0.4}
    assert "llm_error" not in whole_day.columns
    assert sorted(pd.read_csv(io.StringIO(s3.objects[day_29]))["id"]) == [4]

    assert result.s3_objects == 4
    assert result.days == ["2026-12-28", "2026-12-29"]


def test_nothing_is_uploaded_without_upload_s3():
    s3 = FakeS3()
    an.run_agentic_news_etl(news=FIVE, store=MemoryStore(), client=FakeClient(), s3_client=s3, bucket="bucket")
    assert s3.objects == {}


def test_an_empty_window_does_nothing():
    client = FakeClient()
    result = an.run_agentic_news_etl(news=pd.DataFrame(), store=MemoryStore(), client=client)
    assert result.to_dict()["in_window"] == 0
    assert client.prompts == []


class TestLlmClientSelection:
    """How the provider / model are chosen when the caller does not inject a client."""

    @pytest.fixture
    def registry_calls(self, monkeypatch):
        calls = []

        def fake_get_llm_client(provider="openai", config=None):
            calls.append((provider, config))
            return FakeClient()

        monkeypatch.setattr("agents.registry.get_llm_client", fake_get_llm_client)
        for name in ("LLM_PROVIDER", "LLM_MODEL", "LLM_API_KEY_ENV_VAR"):
            monkeypatch.delenv(name, raising=False)
        return calls

    def test_settings_without_an_llm_section_fall_back_to_the_environment(self, monkeypatch, registry_calls):
        # The ETL image imports the repo-root `config` package, whose Settings has no `.agent`.
        monkeypatch.setattr("config.settings.get_settings", lambda: object())
        monkeypatch.setenv("LLM_PROVIDER", "Claude")
        monkeypatch.setenv("LLM_MODEL", "claude-test-model")

        an._llm_client()

        provider, config = registry_calls[0]
        assert provider == "claude"
        assert (config.provider, config.model, config.api_key_env_var) == ("claude", "claude-test-model", None)

    def test_defaults_to_openai_with_the_provider_default_model(self, monkeypatch, registry_calls):
        monkeypatch.setattr("config.settings.get_settings", lambda: object())
        monkeypatch.setenv("LLM_MODEL", "")  # docker compose passes an empty value when unset

        an._llm_client()

        provider, config = registry_calls[0]
        assert provider == "openai"
        assert config.model is None

    def test_settings_with_an_llm_section_are_left_to_the_registry(self, monkeypatch, registry_calls):
        class WithAgent:
            class agent:
                provider = "openai"

        monkeypatch.setattr("config.settings.get_settings", lambda: WithAgent())

        an._llm_client()
        an._llm_client("claude")  # an explicit provider wins

        assert registry_calls == [("openai", None), ("claude", None)]

    def test_the_batch_step_asks_for_a_client_only_when_there_is_work(self, monkeypatch, registry_calls):
        monkeypatch.setattr("config.settings.get_settings", lambda: object())
        store = MemoryStore()

        first = an.run_agentic_news_etl(news=FIVE, store=store, max_rows=1)
        assert (first.attempted, first.provider) == (1, "fake")
        assert len(registry_calls) == 1

        an.run_agentic_news_etl(news=FIVE.iloc[[1]], store=store)  # that article is done already
        assert len(registry_calls) == 1  # no API key needed when nothing is pending


def test_match_articles_prefers_the_id_and_a_successful_href_row():
    existing = [
        {"id": "1", "href": "https://a", "agentic_enabled": True, "llm_error": None},
        {"id": "2", "href": "https://b", "agentic_enabled": True, "llm_error": "boom"},
        {"id": "3", "href": "https://b", "agentic_enabled": True, "llm_error": ""},
        {"id": "4", "href": "https://c", "agentic_enabled": False, "llm_error": None},
    ]
    matches = an._match_articles(["1", "2", "9", "8", "7"], ["", "https://b", "https://b", "https://c", "https://zzz"], existing)
    assert [(m.stored_id, m.done) for m in matches] == [
        ("1", True),    # by id
        ("2", False),   # by id, even though another row with the same href succeeded
        ("3", True),    # by href, the successful row wins
        ("4", False),   # by href, stored without an LLM enrichment
        (None, False),  # unknown
    ]
