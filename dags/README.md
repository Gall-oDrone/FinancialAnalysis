# Apache Airflow orchestration

This folder is the Airflow **DAGs folder** (git-synced into the EKS Airflow release, see
[`k8s/airflow/values-development.yaml`](../k8s/airflow/values-development.yaml), and bind-mounted
into the local docker-compose stack).

```
dags/
├── financial_pipeline/        # helper package (settings + operator factory) — not a DAG
│   ├── config.py              # FA_* settings: env var -> Airflow Variable -> default
│   └── operators.py           # make_container_task(): KubernetesPodOperator | DockerOperator
├── news_pipeline_dag.py       # every 6h
└── stocks_pipeline_dag.py     # every 4h
```

## What runs

Both DAGs orchestrate the **existing container images** — no project code is imported into the
Airflow workers. Each task is `docker run IMAGE <arguments>` (image ENTRYPOINT preserved):

```mermaid
flowchart LR
  subgraph news_pipeline ["news_pipeline (0 */6 * * *)"]
    n1["scrape_news\nscraper img\nrun_news_collector.py"] --> n2["export_raw_news_to_s3\netl img\ningest-news --upload-s3"]
    n2 --> n3["transform_news\netl img\ntransform-news --upload-s3"]
    n3 --> n4["export_genai_news\netl img\nexport-genai --upload-s3"]
  end
  subgraph stocks_pipeline ["stocks_pipeline (0 */4 * * *)"]
    s1["scrape_stocks\nscraper img\nrun_stock_collector.py"] --> s2["export_raw_stocks_to_s3\netl img\ningest-stocks --upload-s3"]
    s2 --> s3["transform_stocks\netl img\ntransform-stocks --upload-s3"]
  end
```

| Task | Image | Command | Reads | Writes |
|------|-------|---------|-------|--------|
| `scrape_news` | `financial-analysis-scraper` | `python WebScraping/run_news_collector.py` | Yahoo Finance | Postgres `financial_news` |
| `export_raw_news_to_s3` | `financial-analysis-etl` | `ingest-news --since S --until U --upload-s3` | Postgres | `s3://<bucket>/raw/news/` |
| `transform_news` | `financial-analysis-etl` | `transform-news --since S --until U --sentiment vader --upload-s3` | Postgres | `s3://<bucket>/transformed/news/` |
| `export_genai_news` | `financial-analysis-etl` | `export-genai --since S --until U --upload-s3` | Postgres | `s3://<bucket>/genai/news/year=/month=/day=/` |
| `scrape_stocks` | `financial-analysis-scraper` | `python WebScraping/run_stock_collector.py` | Yahoo Finance (Bitso books) | Postgres `historical_crypto_stocks` |
| `export_raw_stocks_to_s3` | `financial-analysis-etl` | `ingest-stocks --since S --until U --upload-s3` | Postgres | `s3://<bucket>/raw/stocks/` |
| `transform_stocks` | `financial-analysis-etl` | `transform-stocks --since S-90d --until U --upload-s3` | Postgres | `s3://<bucket>/transformed/stocks/` |

`U = {{ data_interval_end | ds }}`, `S = U - FA_*_LOOKBACK_DAYS`. Scraping is idempotent
(`ON CONFLICT DO NOTHING` / `UNIQUE(book, date)`), so retries and manual re-runs are safe.

The scraper tasks execute the notebooks headlessly through
[`WebScraping/notebook_runner.py`](../WebScraping/notebook_runner.py): `%pip` cells are skipped,
the executed copy is written to `data/notebook_runs/`, and any failing cell makes the task fail
(`NOTEBOOK_FAIL_ON_ERROR=false` restores best-effort mode).

## Settings

All settings are `FA_*` keys resolved as **env var → Airflow Variable (incl. `AIRFLOW_VAR_FA_*`)
→ default** ([`config.py`](financial_pipeline/config.py)). Override any of them from
*Admin → Variables* without redeploying.

| Key | Default | Purpose |
|-----|---------|---------|
| `FA_RUNNER` | `kubernetes` | `kubernetes` (KubernetesPodOperator) or `docker` (DockerOperator) |
| `FA_SCRAPER_IMAGE` / `FA_ETL_IMAGE` | ECR images (k8s) / `financial-analysis-*:latest` (docker) | Task images |
| `FA_K8S_NAMESPACE` | `financial-analysis-dev` | Namespace for task pods (needs [`rbac-pod-launcher.yaml`](../k8s/airflow/rbac-pod-launcher.yaml)) |
| `FA_K8S_CONFIGMAP` / `FA_K8S_SECRET` | `financial-analysis-config` / `financial-analysis-secrets` | Postgres/AWS wiring, same keys as the k8s CronJobs |
| `FA_K8S_SERVICE_ACCOUNT` | *(pod default)* | Set to an IRSA-enabled SA to avoid static AWS keys |
| `FA_K8S_IMAGE_PULL_POLICY` | `Always` | Use `IfNotPresent` for local kind/minikube |
| `FA_DOCKER_NETWORK` / `FA_DOCKER_URL` | `financial_network` / `unix://var/run/docker.sock` | Docker runner |
| `FA_PG_HOST/PORT/DBNAME/USER/PASSWORD` | compose defaults | Docker runner Postgres |
| `FA_AWS_REGION`, `FA_AWS_DEFAULT_BUCKET`, `FA_AWS_NEWS_BUCKET`, `FA_AWS_STOCKS_BUCKET` | from env | S3 targets (`AWS_DEFAULT_BUCKET` is what `--upload-s3` uses) |
| `FA_NEWS_SCHEDULE` / `FA_STOCKS_SCHEDULE` | `0 */6 * * *` / `0 */4 * * *` | Cron schedules |
| `FA_NEWS_TOPICS` | `crypto` | Comma-separated Yahoo Finance market topics |
| `FA_NEWS_LOOKBACK_DAYS` | `1` | ETL window for news |
| `FA_NEWS_SENTIMENT_BACKEND` | `vader` | `vader` / `textblob` / `transformers` |
| `FA_NEWS_ENABLE_GENAI_EXPORT` | `true` | Add the `export_genai_news` task |
| `FA_STOCK_SCRAPE_MAX_ROWS` | `8` | Daily rows stored per book by the scraper |
| `FA_STOCKS_BOOKS` | *(all)* | Optional `--books btc-usd,eth-usd` filter for the ETL steps |
| `FA_STOCKS_RAW_LOOKBACK_DAYS` / `FA_STOCKS_TRANSFORM_LOOKBACK_DAYS` | `7` / `90` | Raw export window / indicator window |
| `FA_TASK_RETRIES`, `FA_ALERT_EMAILS` | `1`, *(none)* | Retries and failure e-mails |

## Run locally (docker-compose)

```bash
# 1. Build the task images with the tags the DAGs expect, plus the Airflow image
docker compose build scraper etl
docker compose --profile airflow build

# 2. Required once: let the Airflow containers write logs and talk to the Docker daemon
echo "AIRFLOW_UID=$(id -u)" >> .env
echo "DOCKER_GID=$(stat -c %g /var/run/docker.sock)" >> .env

# 3. Start Postgres + Airflow (LocalExecutor, own metadata DB)
docker compose --profile airflow up -d
open http://localhost:8080        # admin / admin

# 4. Trigger a run
docker compose exec airflow-scheduler airflow dags trigger stocks_pipeline
docker compose exec airflow-scheduler airflow dags trigger news_pipeline
```

`make airflow-up`, `make airflow-down`, `make airflow-logs` and `make airflow-test` wrap the above.
AWS credentials / buckets are taken from `.env` (`AWS_*`) and forwarded into the task containers.

Task containers run on the `financial_network` network next to the compose `postgres`, so the
DAGs populate the same database you inspect with pgAdmin / the notebooks.

## Deploy on EKS

The `Deploy (Development)` workflow installs the Helm chart with
[`values-development.yaml`](../k8s/airflow/values-development.yaml) (git-sync of this folder,
`FA_*` variables as env) and applies
[`rbac-pod-launcher.yaml`](../k8s/airflow/rbac-pod-launcher.yaml) so the workers can create
pods in `financial-analysis-dev`. Before enabling the DAGs:

1. Set the bucket Variables (`FA_AWS_DEFAULT_BUCKET`, …) in the values file or in the UI.
2. Make sure `financial-analysis-secrets` has `pg-password` (and either static
   `aws-access-key-id`/`aws-secret-access-key` **or** set `FA_K8S_SERVICE_ACCOUNT` to an IRSA SA
   with S3 access).
3. Un-pause `news_pipeline` / `stocks_pipeline` in the UI. The suspended k8s CronJobs in
   `k8s/base/cronjobs-etl.yaml` can stay suspended — Airflow replaces them.

## Tests

```bash
# inside the Airflow image (has both providers)
docker compose --profile airflow run --rm \
  -v "$PWD/tests:/opt/airflow/tests:ro" airflow-scheduler \
  bash -c "cd /opt/airflow && python -m pytest tests/dags -q"
```
