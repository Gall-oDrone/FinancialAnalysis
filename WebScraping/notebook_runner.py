"""
Headless notebook runner shared by the scraper entrypoints.

The scraping logic (Yahoo Finance news + historical prices) lives in the notebooks under
``WebScraping/notebooks``. In production (Airflow / Kubernetes / docker-compose) we execute
those notebooks headlessly with ``nbclient`` instead of re-implementing them, so the notebook
stays the single source of truth.

Behaviour that matters for orchestration:

* ``%pip`` / ``!pip`` cells are neutralised (containers already have their dependencies, and
  pip may not have network access inside the cluster).
* The executed notebook is written to an *output* path (default ``data/notebook_runs``), never
  back onto the source notebook, so container runs don't mutate the repo copy.
* When ``strict`` is enabled (default) any cell that raised makes the process exit non-zero,
  which is what Airflow uses to mark the task failed. Set ``NOTEBOOK_FAIL_ON_ERROR=false`` to
  restore the old "best effort" behaviour.
* ``NOTEBOOK_HEADLESS=1`` is exported so notebooks can detect they are running unattended
  (e.g. re-raise errors that would otherwise only be printed for a human).
"""

from __future__ import annotations

import os
import sys
import traceback
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

PIP_MAGIC_PREFIXES = ("%pip", "!pip", "%conda", "!conda")


def _env_flag(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass
class NotebookRunResult:
    notebook: Path
    output_path: Optional[Path]
    started_at: datetime
    finished_at: datetime
    errors: List[Dict[str, str]] = field(default_factory=list)
    interrupted: bool = False

    @property
    def ok(self) -> bool:
        return not self.errors and not self.interrupted

    @property
    def duration_seconds(self) -> float:
        return (self.finished_at - self.started_at).total_seconds()


def _neutralise_pip_cells(nb, skip_pip: bool) -> int:
    """Replace ``%pip install`` style cells with a no-op comment. Returns count replaced."""
    if not skip_pip:
        return 0
    replaced = 0
    for cell in nb.cells:
        if cell.cell_type != "code":
            continue
        stripped = cell.source.lstrip()
        if stripped.startswith(PIP_MAGIC_PREFIXES):
            cell.source = "# (skipped by notebook_runner: dependencies are pre-installed in the image)\n"
            replaced += 1
    return replaced


def _collect_errors(nb) -> List[Dict[str, str]]:
    errors: List[Dict[str, str]] = []
    for idx, cell in enumerate(nb.cells):
        if cell.cell_type != "code":
            continue
        for output in cell.get("outputs", []):
            if output.get("output_type") == "error":
                errors.append(
                    {
                        "cell": str(idx),
                        "ename": output.get("ename", ""),
                        "evalue": output.get("evalue", ""),
                    }
                )
    return errors


def run_notebook(
    notebook_path: Path,
    *,
    name: Optional[str] = None,
    timeout_seconds: Optional[int] = None,
    output_dir: Optional[Path] = None,
    strict: Optional[bool] = None,
    skip_pip: Optional[bool] = None,
    extra_env: Optional[Dict[str, str]] = None,
) -> NotebookRunResult:
    """
    Execute ``notebook_path`` headlessly and return a :class:`NotebookRunResult`.

    Environment overrides (all optional):
      NOTEBOOK_TIMEOUT_SECONDS   per-notebook execution timeout (default: caller's value / 7200)
      NOTEBOOK_OUTPUT_DIR        where executed copies are written (default: data/notebook_runs)
      NOTEBOOK_FAIL_ON_ERROR     true/false (default true) -> strict mode
      NOTEBOOK_SKIP_PIP          true/false (default true) -> neutralise %pip cells
      NOTEBOOK_SAVE_OUTPUT       true/false (default true) -> write the executed notebook
    """
    import nbformat
    from nbclient import NotebookClient

    notebook_path = Path(notebook_path).resolve()
    if not notebook_path.exists():
        raise FileNotFoundError(f"Notebook not found: {notebook_path}")

    name = name or notebook_path.stem
    timeout_seconds = int(os.getenv("NOTEBOOK_TIMEOUT_SECONDS", timeout_seconds or 7200))
    strict = _env_flag("NOTEBOOK_FAIL_ON_ERROR", True) if strict is None else strict
    skip_pip = _env_flag("NOTEBOOK_SKIP_PIP", True) if skip_pip is None else skip_pip
    save_output = _env_flag("NOTEBOOK_SAVE_OUTPUT", True)

    if output_dir is None:
        output_dir = Path(os.getenv("NOTEBOOK_OUTPUT_DIR", "data/notebook_runs"))
    output_dir = Path(output_dir)

    # Let the notebook know it runs unattended.
    os.environ.setdefault("NOTEBOOK_HEADLESS", "1")
    for key, value in (extra_env or {}).items():
        os.environ[key] = value

    started_at = datetime.now()
    banner = "=" * 70
    print(banner)
    print(f"Executing notebook: {name}")
    print(f"Path:      {notebook_path}")
    print(f"Started:   {started_at:%Y-%m-%d %H:%M:%S}")
    print(f"Timeout:   {timeout_seconds}s   strict={strict}   skip_pip={skip_pip}")
    print(banner, flush=True)

    with open(notebook_path, "r", encoding="utf-8") as fh:
        nb = nbformat.read(fh, as_version=4)

    replaced = _neutralise_pip_cells(nb, skip_pip)
    if replaced:
        print(f"Neutralised {replaced} pip/conda magic cell(s).")

    client = NotebookClient(
        nb,
        timeout=timeout_seconds,
        kernel_name="python3",
        resources={"metadata": {"path": str(notebook_path.parent)}},
        # Keep executing so clean-up cells (driver.quit(), close_connection()) still run;
        # errors are collected afterwards and reported through the exit code.
        allow_errors=True,
    )

    interrupted = False
    fatal: Optional[BaseException] = None
    try:
        client.execute()
    except KeyboardInterrupt:
        interrupted = True
        print("\nExecution interrupted (SIGINT); saving partial results...")
    except Exception as exc:  # kernel died, timeout, ...
        fatal = exc
        print(f"\nExecution aborted: {type(exc).__name__}: {exc}")
        traceback.print_exc()

    finished_at = datetime.now()
    errors = _collect_errors(nb)
    if fatal is not None:
        errors.append({"cell": "-", "ename": type(fatal).__name__, "evalue": str(fatal)})

    output_path: Optional[Path] = None
    if save_output:
        try:
            output_dir.mkdir(parents=True, exist_ok=True)
            output_path = output_dir / f"{name}_{started_at:%Y%m%d_%H%M%S}.ipynb"
            with open(output_path, "w", encoding="utf-8") as fh:
                nbformat.write(nb, fh)
            print(f"Executed notebook saved to: {output_path}")
        except Exception as exc:  # read-only FS etc. -> not fatal
            print(f"Warning: could not save executed notebook: {exc}")

    result = NotebookRunResult(
        notebook=notebook_path,
        output_path=output_path,
        started_at=started_at,
        finished_at=finished_at,
        errors=errors,
        interrupted=interrupted,
    )

    print(banner)
    status = "OK" if result.ok else ("INTERRUPTED" if interrupted else "FAILED")
    print(f"Notebook {name}: {status} in {result.duration_seconds/60:.1f} min")
    for err in errors:
        print(f"  cell[{err['cell']}] {err['ename']}: {err['evalue'][:300]}")
    print(banner, flush=True)
    return result


def run_notebook_cli(notebook_path: Path, *, name: str, default_timeout: int) -> int:
    """Convenience wrapper for ``run_*_collector.py`` scripts: returns a process exit code."""
    strict = _env_flag("NOTEBOOK_FAIL_ON_ERROR", True)
    try:
        result = run_notebook(notebook_path, name=name, timeout_seconds=default_timeout, strict=strict)
    except FileNotFoundError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    if result.interrupted:
        return 130
    if result.errors and strict:
        return 1
    return 0
