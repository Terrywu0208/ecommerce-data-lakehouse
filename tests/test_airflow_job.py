"""The Airflow consumer job (lakehouse.airflow_job) runs the real
pipeline: batches produced by the DAG producer's append_batch are
ingested into Silver and a Gold OBT is built from them.

This tests the job logic directly (the Airflow trigger path itself is
proven in airflow/evidence/); it is the regression for the round-1
finding that the DAGs never touched the lakehouse.
"""

import importlib.util
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.airflow_job import run_job
from lakehouse.spark_session import get_spark

_DAGS_SRC = Path(__file__).resolve().parents[1] / "airflow" / "dags-src"


def _load_append_batch():
    spec = importlib.util.spec_from_file_location(
        "append_batch", _DAGS_SRC / "scripts" / "append_batch.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.append_batch


def test_airflow_job_ingests_batches_and_builds_gold(tmp_path):
    landing = tmp_path / "landing"
    wh = tmp_path / "warehouse"
    append_batch = _load_append_batch()
    append_batch(landing)
    append_batch(landing)  # second run: new unique ids, not duplicates

    report = run_job(landing, wh)
    assert len(report["new_batches"]) == 2
    assert report["silver_orders"] == 48  # 2 batches x 24 orders
    assert report["gold_obt"] > 0

    # run_job stops its own session; use a fresh one for the assertions.
    spark = get_spark("test-airflow-job", driver_memory="1g")
    silver = spark.read.format("delta").load(str(wh / "silver" / "orders"))
    assert silver.count() == silver.select("order_id").distinct().count()
    obt = spark.read.format("delta").load(str(wh / "gold" / "obt"))
    # OBT line totals reconcile with order totals for landed data
    per_order = (obt.groupBy("order_id")
                 .agg(F.round(F.sum("line_total"), 2).alias("lt")))
    joined = per_order.join(
        silver.select("order_id", "total_amount"), "order_id")
    bad = joined.filter(F.abs(F.col("lt") - F.col("total_amount")) > 0.01)
    assert bad.count() == 0

    # Re-running the job processes nothing twice.
    report2 = run_job(landing, wh)
    assert report2["new_batches"] == []
    assert report2["silver_orders"] == 48


def test_airflow_job_retry_after_lost_state_does_not_duplicate_items(
        tmp_path):
    """Regression (round-2 review): if the processed-batches state file
    is lost after a crash (the documented mid-job restart scenario), a
    retry reprocesses the batch — orders MERGE idempotently and items
    must anti-join on item_id instead of appending duplicates."""
    landing = tmp_path / "landing"
    wh = tmp_path / "warehouse"
    append_batch = _load_append_batch()
    append_batch(landing)
    report = run_job(landing, wh)
    assert report["silver_orders"] == 24
    (wh / "_processed_batches.json").unlink()  # simulate lost state
    report2 = run_job(landing, wh)
    assert report2["silver_orders"] == 24
    assert report2["gold_obt"] == report["gold_obt"]


def test_airflow_job_within_batch_duplicate_items_do_not_fan_out(tmp_path):
    """Regression (round-3 review): duplicate item_ids inside a single
    landing file must be de-duplicated before the Bronze append, and
    the Gold row-count verification must agree."""
    landing = tmp_path / "landing"
    wh = tmp_path / "warehouse"
    append_batch = _load_append_batch()
    append_batch(landing)
    items_file = sorted(landing.glob("order_items_batch_*.csv"))[0]
    lines = items_file.read_text().splitlines()
    items_file.write_text("\n".join(lines + [lines[1]]) + "\n")  # dup item
    report = run_job(landing, wh)
    assert report["gold_obt"] == 36  # 24 orders, 36 unique items
