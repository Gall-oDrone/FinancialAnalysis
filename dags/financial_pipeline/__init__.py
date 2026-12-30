"""
Shared helpers for the Financial Analysis Airflow DAGs.

Layout (this folder is synced to the Airflow DAGs folder, see k8s/airflow/values-development.yaml):

    dags/
    ├── financial_pipeline/     <- this package (settings + operator factory)
    ├── news_pipeline_dag.py    <- scrape news -> raw to S3 -> NLP transform -> GenAI JSONL
    └── stocks_pipeline_dag.py  <- scrape prices -> raw to S3 -> indicators transform

The DAGs never import project code directly: every step runs the existing container images
(`services/scraper`, `services/etl`) through a KubernetesPodOperator (EKS) or a
DockerOperator (local docker-compose), selected by the ``FA_RUNNER`` setting.
"""
