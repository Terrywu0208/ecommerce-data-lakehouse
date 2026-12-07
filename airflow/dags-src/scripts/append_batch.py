"""Append one small synthetic orders batch to the landing zone.

Used by the ``ingest_orders`` DAG. Spark-free (it is the *producer* of
raw files), but the files it writes are real pipeline inputs:

- schema is exactly ``lakehouse.pipeline.ORDERS_SCHEMA`` (plus a matching
  order_items file in the items schema), so the downstream Spark job can
  ingest them unchanged — the round-1 version wrote 3 hardcoded rows in
  an incompatible schema on every run;
- order_ids are unique across runs (a small state file in the landing
  dir tracks the next id), so re-running the DAG lands *new* orders,
  never duplicates of the same batch;
- ``total_amount`` is the sum of the batch's item lines for that order,
  so Gold's line_total reconciliation holds for Airflow-landed data too.

Customers cycle through the reference customers (501-520) and products
through the reference products (1-20) that the consumer job seeds into
Bronze; see ``lakehouse.airflow_job``.
"""

import csv
import json
import sys
from datetime import date, timedelta
from pathlib import Path

STATE_FILE = ".batch_state.json"
BASE_DAY = date(2024, 4, 1)
ORDERS_PER_BATCH = 24


def _price(product_id: int) -> float:
    return round(9.99 + product_id * 3.5, 2)


def append_batch(landing_dir: Path) -> Path:
    landing_dir.mkdir(parents=True, exist_ok=True)
    state_path = landing_dir / STATE_FILE
    state = (json.loads(state_path.read_text()) if state_path.exists()
             else {"next_order_id": 900001, "next_item_id": 1, "batch_no": 0})
    state["batch_no"] += 1
    day = BASE_DAY + timedelta(days=state["batch_no"] - 1)

    orders, items = [], []
    for i in range(ORDERS_PER_BATCH):
        oid = state["next_order_id"]
        state["next_order_id"] += 1
        n_items = 1 + (oid % 2)
        total = 0.0
        for k in range(n_items):
            pid = (oid + k) % 20 + 1
            qty = 1 + (oid % 3)
            price = _price(pid)
            total += qty * price
            items.append({
                "item_id": state["next_item_id"], "order_id": oid,
                "product_id": pid, "quantity": qty,
                "unit_price": f"{price:.2f}"})
            state["next_item_id"] += 1
        orders.append({
            "order_id": oid,
            "customer_id": 501 + (oid % 20),
            "order_ts": f"{day.isoformat()} {8 + (i % 10):02d}:15:00",
            "status": "PAID",
            "total_amount": f"{total:.2f}",
            "source_row_no": i + 1})

    batch_file = landing_dir / f"orders_batch_{state['batch_no']:04d}.csv"
    with batch_file.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(orders[0].keys()))
        writer.writeheader()
        writer.writerows(orders)
    items_file = landing_dir / f"order_items_batch_{state['batch_no']:04d}.csv"
    with items_file.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(items[0].keys()))
        writer.writeheader()
        writer.writerows(items)
    state_path.write_text(json.dumps(state))
    print(f"wrote batch file: {batch_file} ({len(orders)} orders, "
          f"{len(items)} items, day {day})")
    return batch_file


if __name__ == "__main__":
    append_batch(Path(sys.argv[1]))
