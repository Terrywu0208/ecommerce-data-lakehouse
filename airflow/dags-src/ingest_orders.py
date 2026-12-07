"""DAG A: ingest_orders -- landing producer (no Spark in this task).

Writes one real, pipeline-schema orders batch (24 orders + their order
items, unique ids across runs) into ``airflow/data/landing/`` and
declares the Silver orders dataset as an Airflow Asset outlet. A
successful run emits an asset event for ``delta://silver/orders``,
which schedules the downstream ``build_gold`` DAG; that DAG's Spark job
ingests the batch into Silver and rebuilds Gold.
"""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

sys.path.insert(0, str(Path(__file__).resolve().parent))

from scripts.append_batch import append_batch  # noqa: E402
from shared_assets import LANDING_DIR, SILVER_ORDERS_ASSET  # noqa: E402


def _ingest() -> None:
    batch_file = append_batch(LANDING_DIR)
    print(f"ingest_orders completed at {datetime.now(timezone.utc).isoformat()}")
    print(f"batch file: {batch_file}")


with DAG(
    dag_id="ingest_orders",
    description="Land a small orders batch and publish the silver/orders asset event [hot-reload v2]",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["lakehouse", "phase2"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
) as dag:
    ingest = PythonOperator(
        task_id="ingest_batch",
        python_callable=_ingest,
        outlets=[SILVER_ORDERS_ASSET],
        execution_timeout=timedelta(minutes=10),
    )

    def _hot_reload_marker() -> None:
        # Added in the hot-reload proof (PHASE2.md): this task did not exist
        # in the version the scheduler started with. Its appearance in the
        # parsed DAG -- with the scheduler never restarted -- is the proof.
        print("hot_reload_marker: DAG hot-reload picked up this new task")

    marker = PythonOperator(
        task_id="hot_reload_marker",
        python_callable=_hot_reload_marker,
    )

    ingest >> marker
