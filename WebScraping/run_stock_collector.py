#!/usr/bin/env python
"""
Headless entrypoint for the Yahoo Finance historical prices collector (StockCollector.ipynb).

Used by Airflow (dags/stocks_pipeline_dag.py), docker-compose and the Kubernetes scraper
image. The notebook remains the single source of truth for the scraping logic; this script
executes it unattended (via WebScraping/notebook_runner.py) and converts failures into an
exit code so the orchestrator can retry / alert.

Environment variables honoured by the notebook:
  STOCK_SCRAPE_MAX_ROWS       most recent daily rows stored per book (default: 8)
  STOCK_SCRAPE_FROM_BOOK      resume from this Bitso book, e.g. "eth-usd" (default: all books)
  CHROME_BIN / CHROMEDRIVER_PATH, PGDB* (see env.example)

Environment variables honoured by the runner:
  NOTEBOOK_TIMEOUT_SECONDS, NOTEBOOK_OUTPUT_DIR, NOTEBOOK_FAIL_ON_ERROR, NOTEBOOK_SKIP_PIP

Usage:
  python WebScraping/run_stock_collector.py
  STOCK_SCRAPE_MAX_ROWS=3 python WebScraping/run_stock_collector.py
"""

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from notebook_runner import run_notebook_cli  # noqa: E402

NOTEBOOK = HERE / "notebooks" / "StockCollector.ipynb"
DEFAULT_TIMEOUT_SECONDS = 2 * 60 * 60  # processing all Bitso USD books


def main() -> int:
    return run_notebook_cli(NOTEBOOK, name="stock_collector", default_timeout=DEFAULT_TIMEOUT_SECONDS)


if __name__ == "__main__":
    sys.exit(main())
