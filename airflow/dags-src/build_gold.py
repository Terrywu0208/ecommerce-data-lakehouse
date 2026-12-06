"""DAG B: build_gold -- asset-scheduled consumer.

This DAG has NO cron/timetable schedule. It is scheduled purely on the
``delta://silver/orders`` Asset, so Airflow starts an ``asset_triggered``
DagRun each time ``ingest_orders`` succeeds and emits an event for that
asset. The task only records the consumption (a timestamped marker file);
the heavy Gold build itself is the Phase 1 Spark pipeline, intentionally not
re-run here.
"""

import sys
from datetime import datetime, timezone
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

sys.path.insert(0, str(Path(__file__).resolve().parent))

from shared_assets import GOLD_MARKER_DIR, SILVER_ORDERS_ASSET  # noqa: E402


def _record_consumption(**context) -> None:
    GOLD_MARKER_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc)
    run_id = context["run_id"]
    marker = GOLD_MARKER_DIR / f"gold_triggered_{ts:%Y%m%dT%H%M%S%f}.txt"
    marker.write_text(
        f"dag_id=build_gold\nrun_id={run_id}\nconsumed_asset=delta://silver/orders\n"
        f"recorded_at={ts.isoformat()}\n"
    )
    print(f"build_gold consumed asset event; marker written: {marker}")


with DAG(
    dag_id="build_gold",
    description="Triggered by the silver/orders asset event; records Gold build trigger",
    schedule=[SILVER_ORDERS_ASSET],
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["lakehouse", "phase2"],
) as dag:
    record = PythonOperator(
        task_id="record_gold_trigger",
        python_callable=_record_consumption,
    )
