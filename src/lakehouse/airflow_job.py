"""The Spark job the Airflow ``build_gold`` DAG actually runs.

Round-1 review found the orchestration layer was a proof-of-pattern
only: the producer landed 3 hardcoded rows in a schema the pipeline
could not ingest, and the consumer wrote a marker file instead of
building Gold. This module is the real consumer work, at demo scale:

1. Seed Bronze dimension tables (20 reference customers, 20 reference
   products) on first run.
2. For every not-yet-processed landing batch: MERGE its orders into
   Silver via `backfill.ingest_orders_day` (real DQ + quarantine path)
   and append its order items to Bronze items.
3. Refresh the Gold One Big Table, then assert the OBT's distinct
   order count equals the count of Silver orders that have items and
   resolvable dimensions (the OBT grain); a mismatch raises and fails
   the Airflow task instead of passing silently. A JSON run report is
   written next to the warehouse. The refresh is incremental
   (`pipeline.build_gold_partition_refresh`, Phase-4 fix): only the
   `order_date` partitions the new batches touch are rewritten via
   replaceWhere — the previous version fully rebuilt Gold on every
   24-order batch, and the per-order delete+append alternative was
   measured 5.1x slower than even that (Phase 4 bench). The first run
   (no Gold yet) still does a full `build_gold`.

Crash/retry safety (round-2 review fix — the first version wrote the
tracking file once at the very end, so a mid-job failure followed by
an Airflow retry re-appended items and fanned Gold out):
- Processed batches are tracked in `<warehouse>/_processed_batches.json`,
  rewritten atomically (tmp file + rename) after *each* batch.
- The items append itself is idempotent: incoming items are anti-joined
  against Bronze items on `item_id`, so even a lost tracking file
  cannot duplicate items. The orders MERGE was already idempotent.
- Known limit: batches are tracked by file name — a corrected batch
  re-landed under the same `orders_batch_*.csv` name is treated as
  already processed (no content hashing in this demo-scale job).
"""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.backfill import ingest_orders_day
from lakehouse.pipeline import (
    ITEMS_SCHEMA,
    ORDERS_SCHEMA,
    _paths,
    _read_csv,
    build_gold,
    build_gold_partition_refresh,
)
from lakehouse.spark_session import get_spark

CUSTOMERS = [
    (501 + i, f"Customer {501 + i}", f"customer{501 + i}@example.com",
     ["US", "CA", "TW", "JP"][i % 4], "2023-01-15")
    for i in range(20)
]
PRODUCTS = [
    (1 + i, f"Product {1 + i}", ["Books", "Games", "Home", "Tech"][i % 4])
    for i in range(20)
]


def _seed_dims(spark, landing: Path, wh: Path) -> None:
    ref = landing / "reference"
    ref.mkdir(parents=True, exist_ok=True)
    cust_csv = ref / "customers.csv"
    if not cust_csv.exists():
        with cust_csv.open("w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["customer_id", "customer_name", "email",
                        "country", "signup_date"])
            w.writerows(CUSTOMERS)
    prod_csv = ref / "products.csv"
    if not prod_csv.exists():
        with prod_csv.open("w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["product_id", "product_name", "category"])
            w.writerows(PRODUCTS)
    p = _paths(landing, wh)
    for key, src in (("bronze_customers", cust_csv),
                     ("bronze_products", prod_csv)):
        if not DeltaTable.isDeltaTable(spark, p[key]):
            df = (_read_csv(spark, str(src))
                  .withColumn("_source_file", F.input_file_name())
                  .withColumn("_ingested_at", F.current_timestamp()))
            df.write.format("delta").mode("overwrite").save(p[key])


def _write_json_atomic(path: Path, payload) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2))
    tmp.replace(path)


def _append_items_idempotent(spark, items, items_path: str) -> int:
    """Append items, skipping any `item_id` already in Bronze.

    The incoming batch is de-duplicated on `item_id` first: a landing
    file carrying the same item twice would otherwise fan Gold out
    even with the anti-join (round-3 review fix).
    """
    items = items.dropDuplicates(["item_id"])
    if not DeltaTable.isDeltaTable(spark, items_path):
        items.write.format("delta").mode("overwrite").save(items_path)
        return items.count()
    existing = spark.read.format("delta").load(items_path).select("item_id")
    fresh = items.join(existing, on="item_id", how="left_anti")
    n = fresh.count()
    if n:
        fresh.write.format("delta").mode("append").save(items_path)
    return n


def run_job(landing_dir: str | Path, warehouse_dir: str | Path) -> dict:
    landing, wh = Path(landing_dir), Path(warehouse_dir)
    spark = get_spark("airflow-gold-job", driver_memory="1g")
    try:
        _seed_dims(spark, landing, wh)
        p = _paths(landing, wh)
        state_file = wh / "_processed_batches.json"
        processed = (json.loads(state_file.read_text())
                     if state_file.exists() else [])
        new_batches = [f for f in sorted(landing.glob("orders_batch_*.csv"))
                       if f.name not in processed]
        new_order_ids: list[int] = []
        for batch in new_batches:
            ingest_orders_day(spark, str(batch), p["silver_orders"])
            items_file = landing / batch.name.replace("orders_batch_",
                                                      "order_items_batch_")
            items = _read_csv(spark, str(items_file), ITEMS_SCHEMA)
            _append_items_idempotent(spark, items, p["bronze_items"])
            batch_orders = _read_csv(spark, str(batch), ORDERS_SCHEMA)
            new_order_ids += [r["order_id"] for r in
                              batch_orders.select("order_id").collect()]
            processed.append(batch.name)
            # Persist progress per batch, atomically: a crash after this
            # point retries only the batches that never completed.
            _write_json_atomic(state_file, processed)
        if new_batches and DeltaTable.isDeltaTable(spark, p["gold_obt"]):
            batch_orders = (spark.read.format("delta")
                            .load(p["silver_orders"])
                            .filter(F.col("order_id").isin(new_order_ids)))
            dates = [str(r["d"]) for r in (
                batch_orders.select(
                    F.to_date("order_ts").alias("d")).distinct().collect())]
            counts = build_gold_partition_refresh(spark, p, dates)
        else:
            counts = build_gold(spark, p)
        silver = spark.read.format("delta").load(p["silver_orders"])
        silver_n = silver.count()
        items = spark.read.format("delta").load(p["bronze_items"])
        # Expected OBT population, computed line-first (an order's
        # product resolvability lives on its items, not on Silver):
        # lines whose order is in Silver and whose customer AND product
        # both resolve. Unresolvable lines are Gold orphans by design.
        customers = spark.read.format("delta").load(p["bronze_customers"])
        products = spark.read.format("delta").load(p["bronze_products"])
        resolvable_lines = (
            items.join(silver.select("order_id", "customer_id"),
                       on="order_id", how="inner")
            .join(customers.select("customer_id").dropDuplicates(),
                  on="customer_id", how="left_semi")
            .join(products.select("product_id").dropDuplicates(),
                  on="product_id", how="left_semi"))
        expected_orders = (resolvable_lines.select("order_id")
                           .distinct().count())
        # Row-count expectation too (round-3 review fix): a distinct-
        # order check alone cannot see duplicated items, which change
        # Gold's row count and line_total sums but not its order count.
        expected_rows = resolvable_lines.count()
        gold = spark.read.format("delta").load(p["gold_obt"])
        gold_orders = gold.select("order_id").distinct().count()
        if gold_orders != expected_orders or counts["gold_obt"] != expected_rows:
            raise RuntimeError(
                f"Gold verification failed: OBT covers {gold_orders} "
                f"distinct orders / {counts['gold_obt']} rows, expected "
                f"{expected_orders} orders / {expected_rows} rows "
                "(Silver orders with items)")
        report = {"new_batches": [f.name for f in new_batches],
                  "silver_orders": silver_n, "gold_obt": counts["gold_obt"],
                  "gold_distinct_orders": gold_orders,
                  "expected_orders_with_items": expected_orders}
        _write_json_atomic(wh / "_last_airflow_job.json", report)
        print(json.dumps(report))
        return report
    finally:
        spark.stop()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--landing", required=True)
    ap.add_argument("--warehouse", required=True)
    args = ap.parse_args()
    run_job(args.landing, args.warehouse)


if __name__ == "__main__":
    main()
