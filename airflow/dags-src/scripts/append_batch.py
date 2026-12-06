"""Append one small synthetic orders batch to the landing zone.

Standalone helper used by the ``ingest_orders`` DAG. Deliberately Spark-free:
it writes a single small CSV batch file (a handful of order rows) into
``airflow/data/landing/`` and prints row/file counts so the Airflow task log
shows exactly what landed. The real Bronze -> Silver Delta load is the
Phase 1 pipeline in ``src/lakehouse``; this script only simulates the arrival
of a new batch so the asset event can fire.
"""

import csv
import sys
from datetime import datetime, timezone
from pathlib import Path


def append_batch(landing_dir: Path) -> Path:
    landing_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc)
    batch_file = landing_dir / f"orders_batch_{ts:%Y%m%dT%H%M%S%f}.csv"
    rows = [
        {"order_id": 900001, "customer_id": 501, "total_amount": "129.99", "order_ts": ts.isoformat()},
        {"order_id": 900002, "customer_id": 502, "total_amount": "59.50", "order_ts": ts.isoformat()},
        {"order_id": 900003, "customer_id": 503, "total_amount": "249.00", "order_ts": ts.isoformat()},
    ]
    with batch_file.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    total_files = len(list(landing_dir.glob("orders_batch_*.csv")))
    print(f"wrote batch file: {batch_file}")
    print(f"rows in this batch: {len(rows)}")
    print(f"total batch files in landing zone: {total_files}")
    return batch_file


if __name__ == "__main__":
    append_batch(Path(sys.argv[1]))
