"""Phase 2 data generation helpers (seeded, pure Python, CSV files only).

Everything here writes plain CSV files under a raw-data directory, exactly
like the Phase 1 generator; Spark only ever reads files. Helpers:

  * write_partition_feed  — a delta feed whose updates all fall inside ONE
    order_date (for the partitioned-MERGE benchmark, scenario 1)
  * generate_cdc          — CDC feeds for orders and customers (scenario 2)
  * write_evolved_orders  — an orders file carrying a new `discount_code`
    column (schema evolution, scenario 4)
  * generate_skewed_items — order items with one hot product (scenario 5)
  * write_micro_batches   — many tiny orders files (compaction, scenario 6)
"""

from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path

from lakehouse.generate_data import ORDER_COLUMNS, _write_csv

STATUSES_NEXT = ["shipped", "delivered"]


def _is_clean_order_row(row: list[str]) -> bool:
    """True when a raw orders CSV row passes the Phase 1 DQ rules."""
    try:
        cid, ts, amount = row[1], row[2], float(row[4])
    except (IndexError, ValueError):
        return False
    if cid == "" or amount < 0:
        return False
    return ts.startswith("2024-") or ts.startswith("2025-")


def write_partition_feed(raw_dir: str | Path, day: date, n_updates: int,
                         n_inserts: int, seed: int = 123,
                         start_order_id: int | None = None) -> dict:
    """Write a delta feed whose rows all belong to a single order_date.

    Updates are sampled from the clean rows of `orders_<day>.csv` (their
    order_ts stays on the same calendar day, so the MERGE touches exactly
    one order_date partition); inserts are brand-new orders on that day.
    Returns ground truth for the feed.
    """
    rng = random.Random(seed)
    raw = Path(raw_dir)
    src = raw / "orders" / f"orders_{day.isoformat()}.csv"
    with open(src, newline="") as f:
        rows = [r for r in csv.reader(f)][1:]
    clean = [r for r in rows if _is_clean_order_row(r)]
    # de-duplicate by order_id (first occurrence wins, like the pipeline)
    seen: dict[int, list[str]] = {}
    for r in clean:
        seen.setdefault(int(r[0]), r)
    clean = list(seen.values())
    updates = rng.sample(clean, min(n_updates, len(clean)))

    if start_order_id is None:
        # order_ids are sequential across days, so the first free id is the
        # max over ALL day files, not just this day's file
        global_max = 0
        for f in sorted((raw / "orders").glob("orders_*.csv")):
            with open(f, newline="") as fh:
                for r in csv.reader(fh):
                    if r and r[0].isdigit():
                        global_max = max(global_max, int(r[0]))
        start_order_id = global_max + 1
    max_row_no = max(int(r[5]) for r in rows)

    feed = []
    row_no = max_row_no
    update_ids = []
    for r in updates:
        row_no += 1
        ts = datetime.combine(day, time(rng.randrange(24), rng.randrange(60),
                                        rng.randrange(60)))
        feed.append((int(r[0]), int(r[1]), ts.strftime("%Y-%m-%d %H:%M:%S"),
                     rng.choice(STATUSES_NEXT),
                     round(rng.uniform(10.0, 900.0), 2), row_no))
        update_ids.append(int(r[0]))
    insert_ids = []
    for _ in range(n_inserts):
        row_no += 1
        oid = start_order_id
        start_order_id += 1
        ts = datetime.combine(day, time(rng.randrange(24), rng.randrange(60),
                                        rng.randrange(60)))
        feed.append((oid, rng.randrange(1, 5001),
                     ts.strftime("%Y-%m-%d %H:%M:%S"),
                     rng.choice(["pending", "paid"]),
                     round(rng.uniform(10.0, 900.0), 2), row_no))
        insert_ids.append(oid)

    out = raw / "orders_delta_partition" / f"orders_delta_{day.isoformat()}.csv"
    _write_csv(out, ORDER_COLUMNS, feed)
    return {"day": day.isoformat(), "updates": len(update_ids),
            "inserts": len(insert_ids), "update_order_ids": update_ids,
            "insert_order_ids": insert_ids, "file": str(out)}


CDC_ORDER_COLUMNS = ORDER_COLUMNS + ["op", "event_ts"]
CDC_CUSTOMER_COLUMNS = ["customer_id", "customer_name", "email", "country",
                        "signup_date", "op", "event_ts"]


def generate_cdc(raw_dir: str | Path, out_dir: str | Path, seed: int = 99,
                 n_order_updates: int = 30, n_order_inserts: int = 20,
                 n_order_deletes: int = 10, n_customer_changes: int = 15,
                 event_day: date = date(2024, 3, 10)) -> dict:
    """Build CDC feeds from an existing Phase 1 raw dataset.

    Orders feed: updates (new status/amount), inserts (new order_ids) and
    deletes (op='D', payload columns carry the last known values). Customers
    feed: attribute changes (country and/or email) for existing customers.
    Every row carries an `op` (I/U/D) and a monotonically increasing
    `event_ts`. Returns ground truth counts + the affected ids.
    """
    rng = random.Random(seed)
    raw, out = Path(raw_dir), Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    order_rows: list[list[str]] = []
    for f in sorted((raw / "orders").glob("orders_*.csv")):
        with open(f, newline="") as fh:
            order_rows.extend([r for r in csv.reader(fh)][1:])
    seen: dict[int, list[str]] = {}
    for r in order_rows:
        if _is_clean_order_row(r):
            seen.setdefault(int(r[0]), r)
    clean = list(seen.values())
    rng.shuffle(clean)
    upd = clean[:n_order_updates]
    dele = clean[n_order_updates:n_order_updates + n_order_deletes]
    next_oid = max(seen) + 1
    next_row_no = max(int(r[5]) for r in order_rows) + 1

    feed, truth = [], {"order_updates": 0, "order_inserts": 0,
                       "order_deletes": 0, "customer_changes": 0}
    seq = 0

    def _ts() -> str:
        nonlocal seq
        seq += 1
        return (datetime.combine(event_day, time(12, 0, 0))
                + timedelta(seconds=seq)).strftime("%Y-%m-%d %H:%M:%S")

    update_ids, delete_ids, insert_ids = [], [], []
    for r in upd:
        feed.append((int(r[0]), int(r[1]), r[2], rng.choice(STATUSES_NEXT),
                     round(rng.uniform(10.0, 900.0), 2), next_row_no, "U",
                     _ts()))
        next_row_no += 1
        update_ids.append(int(r[0]))
        truth["order_updates"] += 1
    for r in dele:
        feed.append((int(r[0]), int(r[1]), r[2], r[3], float(r[4]),
                     next_row_no, "D", _ts()))
        next_row_no += 1
        delete_ids.append(int(r[0]))
        truth["order_deletes"] += 1
    for _ in range(n_order_inserts):
        ts = datetime.combine(event_day, time(rng.randrange(24),
                                            rng.randrange(60)))
        feed.append((next_oid, rng.randrange(1, 5001),
                     ts.strftime("%Y-%m-%d %H:%M:%S"), "paid",
                     round(rng.uniform(10.0, 900.0), 2), next_row_no, "I",
                     _ts()))
        next_row_no += 1
        insert_ids.append(next_oid)
        next_oid += 1
        truth["order_inserts"] += 1
    _write_csv(out / "orders_cdc.csv", CDC_ORDER_COLUMNS, feed)

    with open(raw / "customers" / "customers.csv", newline="") as fh:
        customers = [r for r in csv.reader(fh)][1:]
    changed = rng.sample(customers, min(n_customer_changes, len(customers)))
    cust_feed, changed_ids = [], []
    for r in changed:
        cid = int(r[0])
        new_country = rng.choice([c for c in ["US", "CA", "GB", "DE", "JP",
                                              "AU", "TW"] if c != r[3]])
        cust_feed.append((cid, r[1], f"customer{cid}.new@example.com",
                          new_country, r[4], "U", _ts()))
        changed_ids.append(cid)
        truth["customer_changes"] += 1
    _write_csv(out / "customers_cdc.csv", CDC_CUSTOMER_COLUMNS, cust_feed)

    truth.update({"update_order_ids": update_ids,
                  "delete_order_ids": delete_ids,
                  "insert_order_ids": insert_ids,
                  "changed_customer_ids": changed_ids})
    with open(out / "cdc_ground_truth.json", "w") as f:
        json.dump(truth, f, indent=2)
    return truth


EVOLVED_ORDER_COLUMNS = ORDER_COLUMNS + ["discount_code"]
DISCOUNT_CODES = ["SAVE10", "WELCOME5", "FREESHIP", "VIP20"]


def write_evolved_orders(raw_dir: str | Path, day: date, n_rows: int,
                         seed: int = 5, start_order_id: int = 900_001,
                         with_discount: bool = True) -> Path:
    """Write one day of orders in the *evolved* schema (adds discount_code).

    About 70% of rows carry a discount code, the rest leave it empty (null).
    """
    rng = random.Random(seed)
    rows = []
    for i in range(n_rows):
        ts = datetime.combine(day, time(rng.randrange(24), rng.randrange(60),
                                        rng.randrange(60)))
        code = rng.choice(DISCOUNT_CODES) if (with_discount
                                              and rng.random() < 0.7) else ""
        rows.append((start_order_id + i, rng.randrange(1, 5001),
                     ts.strftime("%Y-%m-%d %H:%M:%S"),
                     rng.choice(["pending", "paid", "shipped"]),
                     round(rng.uniform(10.0, 900.0), 2), i + 1, code))
    out = Path(raw_dir) / "orders_evolved" / f"orders_{day.isoformat()}.csv"
    _write_csv(out, EVOLVED_ORDER_COLUMNS, rows)
    return out


def generate_skewed_items(out_dir: str | Path, n_items: int = 600_000,
                          n_products: int = 500, hot_product: int = 1,
                          hot_share: float = 0.40, seed: int = 17) -> dict:
    """Write order_items with one hot product (~hot_share of all rows)."""
    rng = random.Random(seed)
    others = [p for p in range(1, n_products + 1) if p != hot_product]
    rows = []
    n_hot = 0
    for item_id in range(1, n_items + 1):
        if rng.random() < hot_share:
            pid = hot_product
            n_hot += 1
        else:
            pid = rng.choice(others)
        qty = rng.randrange(1, 6)
        unit = round(rng.uniform(3.0, 500.0), 2)
        rows.append((item_id, rng.randrange(1, 200_001), pid, qty, unit))
    out = Path(out_dir) / "order_items_skewed.csv"
    _write_csv(out, ["item_id", "order_id", "product_id", "quantity",
                     "unit_price"], rows)
    return {"rows": n_items, "hot_product": hot_product, "hot_rows": n_hot,
            "hot_share_actual": n_hot / n_items, "file": str(out)}


def write_micro_batches(out_dir: str | Path, n_batches: int = 50,
                        rows_per_batch: int = 200, seed: int = 3,
                        start_order_id: int = 700_001) -> list[Path]:
    """Write `n_batches` tiny orders CSVs (one per micro-batch append)."""
    rng = random.Random(seed)
    out = Path(out_dir)
    paths = []
    oid = start_order_id
    for b in range(n_batches):
        rows = []
        for i in range(rows_per_batch):
            ts = datetime.combine(date(2024, 4, 1),
                                  time(rng.randrange(24), rng.randrange(60)))
            rows.append((oid, rng.randrange(1, 5001),
                         ts.strftime("%Y-%m-%d %H:%M:%S"),
                         rng.choice(["pending", "paid"]),
                         round(rng.uniform(10.0, 900.0), 2), i + 1))
            oid += 1
        p = out / f"micro_{b:03d}.csv"
        _write_csv(p, ORDER_COLUMNS, rows)
        paths.append(p)
    return paths
