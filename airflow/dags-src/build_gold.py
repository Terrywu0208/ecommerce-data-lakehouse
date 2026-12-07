"""DAG B: build_gold -- asset-scheduled consumer.

This DAG has NO cron/timetable schedule. It is scheduled purely on the
``delta://silver/orders`` Asset, so Airflow starts an ``asset_triggered``
DagRun each time ``ingest_orders`` succeeds and emits an event for that
asset.

The task runs the real Spark job (``lakehouse.airflow_job`` via a
subprocess in the repo's main venv): it ingests every not-yet-processed
landing batch into Silver (Delta MERGE through the DQ/quarantine path),
appends the batch's order items to Bronze, and rebuilds the Gold One
Big Table. Demo scale (24 orders per batch), real pipeline code — the
round-1 version of this DAG only wrote a marker file; that is recorded
in airflow/PHASE2.md as the review finding that prompted this fix.
"""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

sys.path.insert(0, str(Path(__file__).resolve().parent))

from scripts.run_gold_job import run_gold_job  # noqa: E402
from shared_assets import (GOLD_MARKER_DIR, LANDING_DIR, REPO_ROOT,  # noqa: E402
                           SILVER_ORDERS_ASSET, WAREHOUSE_DIR)


def _build_gold(**context) -> None:
    run_gold_job(REPO_ROOT, LANDING_DIR, WAREHOUSE_DIR)
    GOLD_MARKER_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc)
    marker = GOLD_MARKER_DIR / f"gold_triggered_{ts:%Y%m%dT%H%M%S%f}.txt"
    marker.write_text(
        f"dag_id=build_gold\nrun_id={context['run_id']}\n"
        f"consumed_asset=delta://silver/orders\n"
        f"job=lakehouse.airflow_job (real Silver ingest + Gold rebuild)\n"
        f"recorded_at={ts.isoformat()}\n")
    print(f"build_gold completed; marker written: {marker}")


with DAG(
    dag_id="build_gold",
    description="Triggered by the silver/orders asset event; runs the real Silver ingest + Gold build job",
    schedule=[SILVER_ORDERS_ASSET],
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["lakehouse", "phase2"],
    # Phase-4 guardrails: the job is idempotent and crash/retry-safe by
    # design (see lakehouse.airflow_job), so retries are safe to enable;
    # production would also attach an SLA and a failure callback here.
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
) as dag:
    build = PythonOperator(
        task_id="build_gold",
        python_callable=_build_gold,
        execution_timeout=timedelta(minutes=30),
    )
