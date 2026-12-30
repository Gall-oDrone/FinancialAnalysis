# MLOps: MLflow tracking, Hugging Face models, signal evaluation, agent tracing

Local-first setup (no EKS). Everything runs on the docker-compose stack; only MLflow artifacts
and the trading-bot Parquet archive live in S3.

```mermaid
flowchart LR
  subgraph compose ["docker compose"]
    AF["Airflow DAGs\nnews_pipeline / stocks_pipeline\nnews_signal_eval"]
    ETL["etl image\npipelines.etl_cli"]
    ML["mlflow :5000\ntracking · registry · traces"]
    MLPG[("mlflow-postgres")]
    PG[("postgres\nfinancial_db")]
  end
  S3A[("s3://AWS_DEFAULT_BUCKET/mlflow/\nartifacts + models")]
  S3T[("s3://TRADES_ARCHIVE_BUCKET/\ntrades_compacted/ Parquet")]
  HF["Hugging Face Hub"]
  AF --> ETL --> PG
  ETL -- runs / metrics / traces --> ML --> MLPG
  ML -- --serve-artifacts --> S3A
  ETL -- evaluate-news-signal --> S3T
  ETL -- first load, then cached --> HF
```

## 1. Start the stack

```bash
make mlflow-up            # mlflow + mlflow-postgres  ->  http://localhost:5000
docker compose build etl  # picks up mlflow / pyarrow / scipy
```

`.env` keys that matter (see `env.example`):

| Key | Default | Purpose |
|-----|---------|---------|
| `MLFLOW_TRACKING_URI` | `http://mlflow:5000` (inside compose) | Turns tracking **on** in the ETL / Airflow task containers. Unset = no-op. |
| `MLFLOW_ARTIFACTS_DESTINATION` | `s3://$AWS_DEFAULT_BUCKET/mlflow` | Artifact store (proxied by the server). Falls back to a local volume if empty. |
| `TRADES_ARCHIVE_BUCKET` | – | Trading-bot archive bucket, e.g. `your-trades-archive-bucket-name` |
| `ML_SENTIMENT_MODEL_PATH` | `ProsusAI/finbert` | Model for `--sentiment transformers`: HF id, alias (`finbert-tone`) or `models:/news-sentiment@champion` |
| `MLFLOW_TRACING_ENABLED` | `true` | MLflow autolog traces for OpenAI/Anthropic calls (when tracking is on) |
| `AGENTOPS_API_KEY` | – | Opt-in AgentOps sessions (hosted; prompts leave your machine) |
| `HF_TOKEN` | – | Only for gated Hugging Face repos; public models need none |

> [!NOTE]
> Tracking is *opt-in by environment*. Notebooks, tests and ad-hoc CLI runs without
> `MLFLOW_TRACKING_URI` behave exactly as before. A tracking failure (server down, S3 error)
> is logged and ignored — it never fails an ETL task.

## 2. What gets tracked

| Code path | Experiment | Run name | Params | Metrics | Artifacts |
|-----------|-----------|----------|--------|---------|-----------|
| `transform-news` | `etl-news` | `transform_news` | window, backend, model URI | rows, sentiment shares, ticker coverage, duration | sample CSV, schema |
| `agentic_transform` (nested) | `etl-news` | `agentic_transform` | provider, model, task | rows, llm_errors, seconds/row + **LLM traces** | – |
| `transform-news-agentic` | `etl-news` | `agentic_transform_news` | window, max_rows, provider, model | in window, already enriched, attempted, saved, llm_errors, deferred | – (one nested `agentic_transform` run per saved chunk) |
| `export-genai` | `etl-news` | `export_genai` | window, embeddings | records_exported, duration | – (S3 URI tag) |
| `transform-stocks` | `etl-stocks` | `transform_stocks` | window, books | rows, books, indicator NaN shares | sample CSV, schema |
| `evaluate-news-signal` | `news-signal-eval` | `news-signal-<backend>` | window, book, horizons, model | IC, hit rate, bucket returns, coverage per horizon | per-article table |
| `register-model` | `model-registry` | `register-<hf id>` | hf id, labels | – | the model (registered) |

Runs launched by Airflow carry `airflow.dag_id` / `airflow.run_id` / `airflow.task_id` tags, so
you can filter the UI by `tags.airflow.run_id = '<run id>'`.

Implementation: [`src/ml/tracking.py`](../src/ml/tracking.py) (`tracked_run`),
[`src/ml/registry.py`](../src/ml/registry.py), [`src/ml/evaluation/news_signal.py`](../src/ml/evaluation/news_signal.py),
[`src/ml/observability.py`](../src/ml/observability.py).

## 3. Hugging Face models in the Model Registry

```bash
# register FinBERT (public, ~440 MB, cached in the hf_cache volume) and point the alias at it
docker compose run --rm etl register-model --hf-id ProsusAI/finbert --name news-sentiment --alias champion
# candidates for comparison (short aliases accepted)
docker compose run --rm etl register-model --hf-id finbert-tone   --name news-sentiment
docker compose run --rm etl register-model --hf-id twitter-roberta --name news-sentiment

# use the registry alias in the ETL (or set ML_SENTIMENT_MODEL_PATH / FA_SENTIMENT_MODEL)
docker compose run --rm etl transform-news --since 2026-10-20 --until 2026-10-27 \
    --sentiment transformers --model models:/news-sentiment@champion --upload-s3
```

Switching the alias in the MLflow UI (*Models → news-sentiment → champion*) changes which
model the next ETL run uses — no code change, no rebuild.

## 4. Does the sentiment carry signal?

`evaluate-news-signal` joins each article with BTC forward returns computed from the
trading-bot archive (1-minute bars from `trades_compacted/book=btc_usd`), then logs per
horizon: Spearman **IC**, **hit rate** (sign agreement for non-neutral articles), mean return
per sentiment bucket, long–short spread and coverage.

```bash
docker compose run --rm etl evaluate-news-signal --since 2026-10-20 --until 2026-10-27 \
    --backends vader,transformers,transformers:finbert-tone,llm --horizons 1h,4h,24h
```

The `llm` backend scores what the agentic transform stored in Postgres
(`financial_news_transformed.llm_overall_sentiment`; `llm:forward_sentiment` picks another
`llm_*` score). It calls no LLM. Articles without a stored score are left out and reported as
`llm_scored` / `llm_score_coverage`, so enrich the window first (`transform-news-agentic`).

Compare the backends side by side in the `news-signal-eval` experiment (select runs → *Compare*).
The `news_signal_eval` Airflow DAG runs this daily over a settled 7-day window
(`FA_EVAL_BACKENDS`, default `vader,transformers,llm`).

> [!WARNING]
> With a few dozen articles per week the IC is noisy — treat early numbers as a smoke test of
> the plumbing, not as evidence. Let several weeks accumulate before promoting a model on it.

## 5. Agent observability

When tracking is on, every OpenAI/Anthropic call made by the agentic transform is captured as
an MLflow **trace** (prompt, completion, latency, tokens) under the `agentic_transform` run —
open the run and switch to the *Traces* tab. Set `MLFLOW_TRACING_ENABLED=false` to disable.

The agentic transform runs unattended as `transform-news-agentic` (Airflow task
`agentic_transform_news`, opt-in with `FA_NEWS_ENABLE_AGENTIC=true`; see
[`dags/README.md`](../dags/README.md)).

AgentOps is optional: `pip install agentops` (in the `llm` extra) and set `AGENTOPS_API_KEY`;
a session is opened automatically when a client is created through `agents.registry`.

## 6. Tests

```bash
make mlops-test           # tests/ml in a python:3.11 container (no model downloads)
make airflow-test         # DAG integrity, incl. news_signal_eval
```

## Deferred: EKS

Install MLflow with the `community-charts/mlflow` Helm chart, backend store on the
FinancialAnalysis RDS, same S3 artifact root; set `FA_MLFLOW_TRACKING_URI` in
`k8s/airflow/values-development.yaml`. Nothing in the DAGs or the ETL changes.
