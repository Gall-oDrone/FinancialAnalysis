#!/usr/bin/env python
"""
Headless entrypoint for the Yahoo Finance news collector (NewsCollector-Staging.ipynb).

Used by Airflow (dags/news_pipeline_dag.py), the ``scraper`` docker-compose service and the
Kubernetes scraper image. The notebook remains the single source of truth for the scraping
logic; this script only executes it unattended and converts failures into an exit code.

Environment variables honoured by the notebook:
  NEWS_SCRAPE_TOPICS          comma-separated Yahoo Finance market topics (default: crypto)
  CHROME_BIN / CHROMEDRIVER_PATH, PGDB* (see env.example)

Environment variables honoured by the runner (see WebScraping/notebook_runner.py):
  NOTEBOOK_TIMEOUT_SECONDS, NOTEBOOK_OUTPUT_DIR, NOTEBOOK_FAIL_ON_ERROR, NOTEBOOK_SKIP_PIP

Usage:
  python WebScraping/run_news_collector.py
  NEWS_SCRAPE_TOPICS=crypto,stocks python WebScraping/run_news_collector.py
"""

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from notebook_runner import run_notebook_cli  # noqa: E402

NOTEBOOK = HERE / "notebooks" / "NewsCollector-Staging.ipynb"
DEFAULT_TIMEOUT_SECONDS = 3 * 60 * 60  # scrolling + full-article enrichment can be slow


def main() -> int:
    return run_notebook_cli(NOTEBOOK, name="news_collector", default_timeout=DEFAULT_TIMEOUT_SECONDS)


if __name__ == "__main__":
    sys.exit(main())
