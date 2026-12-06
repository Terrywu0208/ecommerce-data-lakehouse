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
GOLD_MARKER_DIR = AIRFLOW_DIR / "data" / "gold_triggered"

# Logical dataset representing the Silver orders Delta table produced by the
# Phase 1 Medallion pipeline (data/warehouse/silver/orders). Phase 2 keeps the
# producer task Spark-free; the asset URI is the contract, not the payload.
SILVER_ORDERS_ASSET = Asset("delta://silver/orders")
