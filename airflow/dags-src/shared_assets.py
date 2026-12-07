"""Shared definitions for the lakehouse Airflow DAGs.

This module is the single source of truth for the Airflow Assets that wire
the Phase 2 DAGs together:

- ``ingest_orders`` (producer) declares ``SILVER_ORDERS_ASSET`` as an outlet.
- ``build_gold`` (consumer) is scheduled on that same asset, so Airflow
  creates an ``asset_triggered`` DagRun for it whenever the producer task
  succeeds and emits an asset event.

Paths are derived from this file's location so the same code works both in
``airflow/dags-src/`` (the editable "git repo") and in ``airflow/dags-live/``
(the GitSync target the scheduler actually reads): in both cases the repo
root is two directories up.
"""

from pathlib import Path

from airflow.sdk import Asset

REPO_ROOT = Path(__file__).resolve().parents[2]
AIRFLOW_DIR = REPO_ROOT / "airflow"
LANDING_DIR = AIRFLOW_DIR / "data" / "landing"
WAREHOUSE_DIR = AIRFLOW_DIR / "data" / "warehouse"
GOLD_MARKER_DIR = AIRFLOW_DIR / "data" / "gold_triggered"

# Logical dataset representing the Silver orders Delta table. Since the
# round-1 review fix, the producer lands real pipeline-schema batches and
# the consumer runs the real Spark job (lakehouse.airflow_job) that
# ingests them into Silver and rebuilds Gold in WAREHOUSE_DIR.
SILVER_ORDERS_ASSET = Asset("delta://silver/orders")
