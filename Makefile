.PHONY: help install install-dev test lint format clean run

help: ## Show this help message
	@echo 'Usage: make [target]'
	@echo ''
	@echo 'Available targets:'
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-15s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

install: ## Install the package
	pip install -e .

install-dev: ## Install development dependencies
	pip install -e ".[dev]"
	pre-commit install

test: ## Run tests
	pytest

test-cov: ## Run tests with coverage
	pytest --cov=. --cov-report=html --cov-report=term-missing

lint: ## Run linting checks
	flake8 .
	pylint .
	mypy . --ignore-missing-imports || true

format: ## Format code
	black .
	isort .

format-check: ## Check code formatting
	black --check .
	isort --check-only .

clean: ## Clean build artifacts
	rm -rf build/
	rm -rf dist/
	rm -rf *.egg-info
	rm -rf .pytest_cache/
	rm -rf .mypy_cache/
	rm -rf htmlcov/
	rm -rf .coverage
	find . -type d -name __pycache__ -exec rm -r {} +
	find . -type f -name "*.pyc" -delete
	find . -type f -name "*.pyo" -delete

run: ## Run the application (placeholder - customize as needed)
	python -m WebScraping.WebScraper

# -----------------------------------------------------------------------------
# Local Apache Airflow (docker compose profile `airflow`, see dags/README.md)
# -----------------------------------------------------------------------------
airflow-build: ## Build scraper/etl task images + the local Airflow image
	docker compose build scraper etl
	docker compose --profile airflow build

airflow-up: ## Start Postgres + Airflow (UI: http://localhost:8080, admin/admin)
	@mkdir -p logs/airflow
	docker compose --profile airflow up -d

airflow-down: ## Stop the Airflow stack (keeps volumes)
	docker compose --profile airflow down

airflow-logs: ## Tail scheduler + webserver logs
	docker compose --profile airflow logs -f airflow-scheduler airflow-webserver

airflow-trigger-%: ## Trigger a DAG, e.g. `make airflow-trigger-stocks_pipeline`
	docker compose exec airflow-scheduler airflow dags trigger $*

airflow-test: ## Run the DAG integrity tests inside the Airflow image
	docker compose --profile airflow run --rm --no-deps \
		-e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow.db \
		-v "$(CURDIR)/tests:/opt/airflow/tests:ro" airflow-scheduler \
		bash -c "pip install -q pytest && airflow db migrate >/dev/null 2>&1; cd /opt/airflow && python -m pytest tests/dags -q -p no:cacheprovider"

# -----------------------------------------------------------------------------
# MLOps: MLflow tracking server + model registry (docker compose profile `mlops`, docs/mlops.md)
# -----------------------------------------------------------------------------
mlflow-up: ## Start MLflow + its Postgres (UI: http://localhost:5000; artifacts in S3)
	docker compose --profile mlops up -d

mlflow-down: ## Stop the MLflow stack (keeps volumes)
	docker compose --profile mlops down

mlflow-logs: ## Tail MLflow server logs
	docker compose --profile mlops logs -f mlflow

register-finbert: ## Register ProsusAI/finbert as news-sentiment@champion in the MLflow registry
	docker compose run --rm etl register-model --hf-id ProsusAI/finbert --name news-sentiment --alias champion

mlops-test: ## Run tests/ml (tracking, registry helpers, signal evaluation) in a cached python:3.11 image
	@docker image inspect financial-analysis-mltest:latest >/dev/null 2>&1 || ( \
		docker run --name fa-mltest-base python:3.11-slim bash -c \
			"pip install -q 'mlflow>=3.4,<4' pandas numpy scipy pyarrow pytest python-dotenv" \
		&& docker commit fa-mltest-base financial-analysis-mltest:latest >/dev/null \
		&& docker rm fa-mltest-base >/dev/null )
	docker run --rm -v "$(CURDIR):/ws:ro" -w /ws -e HOME=/tmp -e MLFLOW_TRACKING_URI= \
		financial-analysis-mltest:latest python -m pytest tests/ml -q -p no:cacheprovider --noconftest

