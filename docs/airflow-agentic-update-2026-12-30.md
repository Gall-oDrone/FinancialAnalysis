# Airflow orchestration and the agentic (LLM) step: update of 2026-12-30

Status as of 2026-12-30 21:00 UTC. The changes were made on 2026-12-29; this note also covers the
first day of scheduled runs.

## Summary

- **Apache Airflow now runs the two scraping pipelines** on the local docker-compose stack:
  `news_pipeline` every 6 hours and `stocks_pipeline` once a day at 23:30 UTC. Before this update
  the DAGs and their tests existed, but Airflow had never been started.
- **The agentic (LLM) news enrichment can run unattended.** There is a new CLI command,
  `transform-news-agentic`, and an opt-in Airflow task, `agentic_transform_news`. The task is off
  by default because it spends LLM calls.
- **`evaluate-news-signal` has an `llm` backend** that scores the stored LLM sentiment against BTC
  forward returns. It calls no LLM.
- **Three problems that stopped the DAGs from working were fixed** (see [Problems fixed](#problems-fixed)).

All seven scheduled runs of the first day succeeded.

## What changed

| Area | Files | Change |
|------|-------|--------|
| LLM step | [`src/pipelines/agentic_news.py`](../src/pipelines/agentic_news.py) (new), [`src/pipelines/etl_cli.py`](../src/pipelines/etl_cli.py) | `transform-news-agentic` command and the batch step behind it |
| Evaluation | [`src/ml/evaluation/news_signal.py`](../src/ml/evaluation/news_signal.py) | `llm` backend (`llm:forward_sentiment` picks another `llm_*` score) |
| DAGs | [`dags/news_pipeline_dag.py`](../dags/news_pipeline_dag.py), [`dags/stocks_pipeline_dag.py`](../dags/stocks_pipeline_dag.py), [`dags/news_signal_eval_dag.py`](../dags/news_signal_eval_dag.py), [`dags/financial_pipeline/`](../dags/financial_pipeline/) | Opt-in task `agentic_transform_news`; stocks schedule `30 23 * * *`; `llm` added to the default evaluation backends; LLM settings and API keys passed to the task |
| Compose and images | [`docker-compose.yml`](../docker-compose.yml), [`.dockerignore`](../.dockerignore), [`Storage/CloudStorage.py`](../Storage/CloudStorage.py) | New Airflow settings; collector notebooks included in the scraper image; import fix |
| Tests | [`tests/test_agentic_news_etl.py`](../tests/test_agentic_news_etl.py) (new), [`tests/test_etl_cli.py`](../tests/test_etl_cli.py), [`tests/ml/test_news_signal.py`](../tests/ml/test_news_signal.py), [`tests/dags/test_dag_integrity.py`](../tests/dags/test_dag_integrity.py) | 34 new tests |
| Docs | [`dags/README.md`](../dags/README.md), [`mlops.md`](mlops.md), [`../README.md`](../README.md), [`../env.example`](../env.example) | Settings, schedules and the LLM step |

## The LLM step

```mermaid
flowchart LR
  scrape["scrape_news"] --> raw["export_raw_news_to_s3"]
  raw --> vader["transform_news (VADER)"]
  vader --> genai["export_genai_news"]
  raw -. "FA_NEWS_ENABLE_AGENTIC=true" .-> llm["agentic_transform_news (LLM)"]
  llm --> pg[("Postgres: financial_news_transformed")]
  llm --> s3[("S3: agentic=true/ paths")]
  llm --> mlflow["MLflow run and LLM traces"]
```

`transform-news-agentic` runs the agentic path of `notebooks/etl/ETL-Transform-Text.ipynb`
(`FinancialMetricsTask`) and writes the same Postgres table and S3 paths. Unlike the notebook it
is built to be run repeatedly:

- An article that already has a successful enrichment is skipped (matched by id, then by href).
- `--max-rows` caps the LLM calls of one run. The oldest articles go first; the rest waits for
  the next run.
- Results are saved every 25 rows (`--save-every`).
- A row whose LLM call failed is not saved, so the next run retries it. A run in which every
  call fails exits with an error.
- With `--upload-s3` it writes one CSV per article and one CSV per article day. The day file is
  rebuilt from Postgres, so it always holds every enriched article of that day.
- Each run is an MLflow run `agentic_transform_news` in experiment `etl-news`, with the LLM
  calls as traces.

| Setting | Default | Purpose |
|---------|---------|---------|
| `FA_NEWS_ENABLE_AGENTIC` | `false` | Adds `agentic_transform_news` to `news_pipeline` |
| `FA_NEWS_AGENTIC_MAX_ROWS` | `200` | LLM calls per run of that task (`0` = no cap) |
| `FA_LLM_PROVIDER` / `FA_LLM_MODEL` | `LLM_PROVIDER` / `LLM_MODEL`, else `openai` / `gpt-4o-mini` | LLM used by the task |
| `FA_STOCKS_SCHEDULE` | `30 23 * * *` | Stocks schedule (UTC) |
| `FA_EVAL_BACKENDS` | `vader,transformers,llm` | Backends of `news_signal_eval` |

## Operating it

```bash
# Start / stop Airflow (UI: http://localhost:8080). Its database is kept.
mkdir -p logs/airflow
docker compose --profile airflow up -d airflow-postgres airflow-init airflow-webserver airflow-scheduler
docker compose --profile airflow stop airflow-webserver airflow-scheduler

# Pause / resume one pipeline
docker compose --profile airflow exec airflow-scheduler airflow dags pause stocks_pipeline
docker compose --profile airflow exec airflow-scheduler airflow dags unpause stocks_pipeline

# Turn the LLM step on: one LLM call per new article, every 6 hours
echo 'FA_NEWS_ENABLE_AGENTIC=true' >> .env
docker compose --profile airflow up -d airflow-webserver airflow-scheduler

# Enrich older articles by hand: one LLM call per article in the window
docker compose run --rm etl transform-news-agentic --since 2026-10-23 --until 2026-12-27 --upload-s3

# Score the stored LLM sentiment against BTC forward returns (a window that is already enriched)
docker compose run --rm etl evaluate-news-signal --since 2026-11-08 --until 2026-11-15 --backends vader,llm
```

`.env` needs `AIRFLOW_UID` and `DOCKER_GID` once; see [`dags/README.md`](../dags/README.md).

## Verification

**Tests.** Full suite: 273 passed, 5 failed, 2 skipped. The 5 failures were failing before this
update (see [Known issues](#known-issues-and-follow-ups)). DAG integrity tests: 23 passed. MLOps
tests: 23 passed, 1 skipped.

**Live test of the LLM step,** run through Airflow and capped at 2 articles: 2 calls to OpenAI
`gpt-4o-mini`, 2 rows saved, 2 per-article CSVs and 1 day file in S3, 2 LLM traces in MLflow.
A second check on a day that was already enriched reported 34 of 34 articles as done and made
no LLM call.

**Scheduled runs.**

| Started (UTC) | Pipeline | Result |
|---------------|----------|--------|
| 2026-12-29 22:18 | `stocks_pipeline` | Success. `scrape_stocks` failed once and passed on its retry, after the import fix below. 52 rows added; 206 raw and 2,014 transformed rows exported to S3. |
| 2026-12-29 22:18 | `news_pipeline` | Success in 18 min. 121 articles of the two-day window exported as raw CSV, transformed CSV and GenAI JSONL. |
| 2026-12-29 23:30 | `stocks_pipeline` | Success in 1 min |
| 2026-12-30 00:00, 06:00, 12:00, 18:00 | `news_pipeline` | Success, 8 to 18 min each |

## Problems fixed

1. **The scraper image had no collector notebooks.** `.dockerignore` excluded
   `WebScraping/notebooks/`, so every Airflow scrape task would have stopped with "Notebook not
   found". The two collector notebooks are now an exception. Rebuild the scraper image after
   changing them.
2. **The stock notebook could not import `CloudStorage` in the scraper image.**
   `Storage/CloudStorage.py` imported a helper from `src/` at load time, and the scraper image
   ships no `src/`. The helper is now imported inside the one function that uses it.
3. **The ETL image has no LLM settings.** There `config` resolves to the repo-root package
   (`/app` comes before `/app/src` on `PYTHONPATH`), whose settings have no `agent` section. The
   new command reads `LLM_PROVIDER` and `LLM_MODEL` from the environment in that case.
4. **The DAGs forwarded a variable that nothing reads.** `ENABLE_AGENTIC_TRANSFORM` is now
   `LLM_ENABLE_AGENTIC_TRANSFORM`, the name the settings use.

## Known issues and follow-ups

1. **Daily stock candles are stored incomplete and never corrected.** The collector also stores
   the day that is still in progress, and an existing `(book, date)` row is never updated
   (`ON CONFLICT DO NOTHING`). The daily run is therefore late in the UTC day, and each candle
   covers 00:00 to 23:30. Updating existing rows on conflict would make every past day exact.
2. **The Airflow UI uses the default login `admin` / `admin`,** is published on all network
   interfaces, and can start containers through the Docker socket. Keep it to a trusted network,
   or bind port 8080 to `127.0.0.1` and change the password.
3. **The MLflow UI refuses requests to `localhost:5000`** ("Invalid Host header"). The
   allowed-hosts list in `services/mlflow/entrypoint.sh` names `localhost` and `127.0.0.1`
   without the port.
4. **The LLM step is off, and older articles are not enriched.** As of 2026-12-29, 2,641 of 4,695
   distinct articles had no LLM enrichment. The scheduled task only looks at the last two days.
5. **`news_signal_eval` is paused.** Its `llm` backend needs enriched articles in the evaluated
   window.
6. **Five tests in `tests/test_etl_transform.py` fail.** Two show a real defect: with pandas 3,
   line breaks inside text fields are no longer replaced in the CSVs sent to S3. Three patch
   attributes that no longer exist.
7. **Other agentic code paths still assume `settings.agent`** and fail in the ETL image:
   `export_genai_to_s3_from_db(use_agentic_only=True)` in `etl_cli.py` and the agentic stage in
   `pipeline.py`.
8. **The ETL image shows no INFO logs on the console,** so Airflow task logs contain only
   `print` output.
9. **`make airflow-up` also starts the one-off `scraper` container,** because a bare
   `docker compose --profile airflow up -d` starts every default service. Start the four Airflow
   services by name, as above.
10. **Claude cannot be selected in the ETL image yet.** It ships the OpenAI SDK but not
    `anthropic`.
11. **The local `scraper` and `etl` images were updated by adding the changed files on top of
    the existing images,** to keep the browser and library versions that were already tested.
    `docker compose build scraper etl` rebuilds them from the Dockerfiles with current
    dependency versions.
12. **EKS is still on hold.** Nothing in this update was deployed there.
