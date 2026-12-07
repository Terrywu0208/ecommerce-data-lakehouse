"""Subprocess runner for the build_gold DAG task.

Airflow itself runs in its own venv (no PySpark), so the DAG task
shells out to the repo's main venv python and runs
``lakehouse.airflow_job`` — the real Spark job that ingests the landed
batches into Silver and rebuilds the Gold table. Fails the task if the
job exits non-zero.
"""

import os
import subprocess
import sys
from pathlib import Path


def run_gold_job(repo_root: Path, landing_dir: Path,
                 warehouse_dir: Path) -> None:
    python = repo_root / ".venv" / "bin" / "python"
    if not python.exists():
        raise RuntimeError(
            f"main venv python not found at {python}; run the repo "
            "quick start first (python3 -m venv .venv && pip install "
            "-r requirements.txt)")
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root / "src")
    if "JAVA_HOME" not in env:
        # Only this repo's own JRE location (scripts/fetch_jre.sh) — the
        # repo must not depend on any other project's files.
        cand = repo_root / "infra" / "jre"
        if cand.exists():
            env["JAVA_HOME"] = str(cand)
    for var in ("http_proxy", "https_proxy", "all_proxy",
                "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        env.pop(var, None)
    proc = subprocess.run(
        [str(python), "-m", "lakehouse.airflow_job",
         "--landing", str(landing_dir), "--warehouse", str(warehouse_dir)],
        env=env, capture_output=True, text=True, timeout=1800)
    print(proc.stdout)
    if proc.returncode != 0:
        print(proc.stderr, file=sys.stderr)
        raise RuntimeError(f"airflow_job failed with exit {proc.returncode}")
