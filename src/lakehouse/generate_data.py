"""Synthetic e-commerce data generator (seeded, pure Python).

Writes CSV files laid out like an S3 landing bucket:

    <out>/customers/customers.csv
    <out>/products/products.csv
    <out>/orders/orders_YYYY-MM-DD.csv            (one file per day)
    <out>/order_items/order_items_YYYY-MM-DD.csv  (one file per day)
    <out>/orders_delta/orders_delta_YYYY-MM-DD.csv (next-day upsert feed)
    <out>/ground_truth.json

Anomalies are injected into the orders feed at a known rate, on disjoint row
sets so ground truth is exact:

  * negative_amount      total_amount negated
  * null_customer_id     customer_id left empty
  * bad_timestamp        order_ts in 1998 or 2031 (outside the valid range)
  * duplicate_order_id   extra copy of a clean row appended at end of file

Ground truth (counts per type, rows written, clean row count) is recorded in
ground_truth.json so the pipeline's quarantine output can be verified against
it by the tests.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path

CATEGORIES = ["electronics", "apparel", "grocery", "books", "home", "sports"]
COUNTRIES = ["US", "CA", "GB", "DE", "JP", "AU", "TW"]
STATUSES = ["pending", "paid", "shipped", "delivered", "cancelled"]

ORDER_COLUMNS = ["order_id", "customer_id", "order_ts", "status",
                 "total_amount", "source_row_no"]


def _write_csv(path: Path, header: list[str], rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def generate_all(out_dir: str | Path, seed: int = 42, n_days: int = 5,
                 orders_per_day: int = 40_000, n_customers: int = 5_000,
                 n_products: int = 500, anomaly_rate: float = 0.005,
                 delta_updates: int = 10_000, delta_inserts: int = 10_000,
                 start: date = date(2024, 3, 1),
                 write_items: bool = True) -> dict:
    rng = random.Random(seed)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    # ---- dimension tables -------------------------------------------------
    customers = [
        (cid, f"Customer {cid}", f"customer{cid}@example.com",
         rng.choice(COUNTRIES),
         (date(2020, 1, 1) + timedelta(days=rng.randrange(1400))).isoformat())
        for cid in range(1, n_customers + 1)
    ]
    _write_csv(out / "customers" / "customers.csv",
               ["customer_id", "customer_name", "email", "country", "signup_date"],
               customers)

    products = [
        (pid, f"Product {pid}", rng.choice(CATEGORIES),
         round(rng.uniform(3.0, 500.0), 2))
        for pid in range(1, n_products + 1)
    ]
    _write_csv(out / "products" / "products.csv",
               ["product_id", "product_name", "category", "price"], products)
    price_by_id = {pid: price for pid, _, _, price in products}

    # ---- daily orders + items --------------------------------------------
    ground_truth = {
        "seed": seed, "orders_per_day": orders_per_day, "n_days": n_days,
        "anomaly_rate": anomaly_rate,
        "anomalous": {"negative_amount": 0, "null_customer_id": 0,
                      "bad_timestamp": 0, "duplicate_order_id": 0},
        "order_rows_written": 0, "item_rows_written": 0,
        "delta": {"updates": delta_updates, "inserts": delta_inserts},
    }
    n_anom = int(orders_per_day * anomaly_rate)
    next_order_id = 1
    source_row_no = 0
    next_item_id = 1
    clean_order_ids: list[int] = []

    for day_offset in range(n_days):
        day = start + timedelta(days=day_offset)
        idx = list(range(orders_per_day))
        rng.shuffle(idx)
        neg_idx = set(idx[:n_anom])
        null_idx = set(idx[n_anom:2 * n_anom])
        ts_idx = set(idx[2 * n_anom:3 * n_anom])
        anomalous_idx = neg_idx | null_idx | ts_idx
        dup_sources = [i for i in idx[3 * n_anom:3 * n_anom + n_anom]]

        order_rows, item_rows = [], []
        for i in range(orders_per_day):
            oid = next_order_id
            next_order_id += 1
            cid = rng.randrange(1, n_customers + 1)
            ts = datetime.combine(day, time(rng.randrange(24), rng.randrange(60),
                                            rng.randrange(60)))
            items = []
            total = 0.0
            for _ in range(rng.choice([1, 2, 2, 3])):
                pid = rng.randrange(1, n_products + 1)
                qty = rng.randrange(1, 6)
                unit = round(price_by_id[pid] * rng.uniform(0.9, 1.1), 2)
                items.append((next_item_id, oid, pid, qty, unit))
                next_item_id += 1
                total += qty * unit
            total = round(total, 2)

            customer_cell: int | str = cid
            ts_cell = ts.strftime("%Y-%m-%d %H:%M:%S")
            if i in neg_idx:
                total = -abs(total)
                ground_truth["anomalous"]["negative_amount"] += 1
            if i in null_idx:
                customer_cell = ""
                ground_truth["anomalous"]["null_customer_id"] += 1
            if i in ts_idx:
                bad = ts.replace(year=rng.choice([1998, 2031]))
                ts_cell = bad.strftime("%Y-%m-%d %H:%M:%S")
                ground_truth["anomalous"]["bad_timestamp"] += 1

            source_row_no += 1
            row = (oid, customer_cell, ts_cell, rng.choice(STATUSES), total,
                   source_row_no)
            order_rows.append(row)
            item_rows.extend(items)
            if i not in anomalous_idx:
                clean_order_ids.append(oid)

        # duplicate copies of clean rows, appended after all originals so the
        # original always has the smaller source_row_no (first occurrence wins)
        by_index = {r[0]: r for r in order_rows}
        first_id_of_day = order_rows[0][0]
        for i in dup_sources:
            src = by_index[first_id_of_day + i]
            source_row_no += 1
            order_rows.append((src[0], src[1], src[2], src[3], src[4],
                               source_row_no))
            ground_truth["anomalous"]["duplicate_order_id"] += 1

        _write_csv(out / "orders" / f"orders_{day.isoformat()}.csv",
                   ORDER_COLUMNS, order_rows)
        if write_items:
            _write_csv(out / "order_items" / f"order_items_{day.isoformat()}.csv",
                       ["item_id", "order_id", "product_id", "quantity",
                        "unit_price"],
                       item_rows)
            ground_truth["item_rows_written"] += len(item_rows)
        ground_truth["order_rows_written"] += len(order_rows)

    # ---- next-day delta feed (updates + inserts, no anomalies) ------------
    delta_day = start + timedelta(days=n_days)
    update_ids = rng.sample(clean_order_ids, min(delta_updates, len(clean_order_ids)))
    delta_rows = []
    for oid in update_ids:
        cid = rng.randrange(1, n_customers + 1)
        ts = datetime.combine(delta_day, time(rng.randrange(24), rng.randrange(60)))
        source_row_no += 1
        delta_rows.append((oid, cid, ts.strftime("%Y-%m-%d %H:%M:%S"),
                           rng.choice(["shipped", "delivered"]),
                           round(rng.uniform(10.0, 900.0), 2), source_row_no))
    for _ in range(delta_inserts):
        oid = next_order_id
        next_order_id += 1
        cid = rng.randrange(1, n_customers + 1)
        ts = datetime.combine(delta_day, time(rng.randrange(24), rng.randrange(60)))
        source_row_no += 1
        delta_rows.append((oid, cid, ts.strftime("%Y-%m-%d %H:%M:%S"),
                           rng.choice(["pending", "paid"]),
                           round(rng.uniform(10.0, 900.0), 2), source_row_no))
    _write_csv(out / "orders_delta" / f"orders_delta_{delta_day.isoformat()}.csv",
               ORDER_COLUMNS, delta_rows)
    ground_truth["delta"]["update_order_ids"] = update_ids
    ground_truth["total_anomalous"] = sum(ground_truth["anomalous"].values())
    ground_truth["clean_order_rows"] = (ground_truth["order_rows_written"]
                                        - ground_truth["total_anomalous"])

    with open(out / "ground_truth.json", "w") as f:
        json.dump(ground_truth, f, indent=2)
    return ground_truth


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--days", type=int, default=5)
    ap.add_argument("--orders-per-day", type=int, default=40_000)
    ap.add_argument("--customers", type=int, default=5_000)
    ap.add_argument("--products", type=int, default=500)
    ap.add_argument("--anomaly-rate", type=float, default=0.005)
    ap.add_argument("--delta-updates", type=int, default=10_000)
    ap.add_argument("--delta-inserts", type=int, default=10_000)
    args = ap.parse_args()
    gt = generate_all(args.out, seed=args.seed, n_days=args.days,
                      orders_per_day=args.orders_per_day,
                      n_customers=args.customers, n_products=args.products,
                      anomaly_rate=args.anomaly_rate,
                      delta_updates=args.delta_updates,
                      delta_inserts=args.delta_inserts)
    print(json.dumps({k: v for k, v in gt.items() if k != "delta"}, indent=2))
    print("delta:", gt["delta"]["updates"], "updates +",
          gt["delta"]["inserts"], "inserts")


if __name__ == "__main__":
    main()
