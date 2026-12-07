"""Ingest a REAL dataset: UCI Online Retail (Phase-4 review fix).

Every other feed in this repo is synthetic and co-designed with the DQ
rules — the rules could not lose. This module converts the public UCI
Online Retail dataset (541,909 real transaction lines, Dec 2010 –
Dec 2011, https://archive.ics.uci.edu/dataset/352/online+retail,
CC BY 4.0) into the repo's landing layout and runs the unchanged
pipeline + reconciliation over it, reporting what the rules do to data
they were not designed around. Headline lessons (measured, see
benchmarks/results-phase4.md):

- ~25% of real lines carry no CustomerID at all; at order level every
  such invoice is quarantined by `customer_id_not_null` — correct per
  contract, but a scale of "anomaly" no synthetic rate prepared us for.
- Real cancellations/returns produce negative invoice totals and are
  quarantined by `amount_not_negative`: a rule written against
  synthetic fraud treats a legitimate business event as an anomaly.
  Production would model returns as their own flow, not quarantine.
- The original DQ timestamp window (2023–2026, fitted to the
  generator) quarantined 100% of this feed before the window was made
  an era-agnostic contract parameter (see `dq.py`).

Mapping decisions (the dataset's shape is not the repo's shape):
- An order is one InvoiceNo; a leading 'C' marks a cancellation
  (status `cancelled`, order_id is the numeric remainder).
- StockCode is alphanumeric, so products get surrogate ids assigned
  in sorted StockCode order; the mapping is written to
  `landing/_stockcode_map.csv` for audit. The dataset has no
  product category, so category is the constant "Retail", and it has
  no customer names/emails, so customers carry an empty email and a
  generated display name — no PII is invented.
- total_amount is the invoice sum of Quantity * UnitPrice, rounded to
  cents, exactly as the generator computes it.

Usage:
    python -m lakehouse.ingest_real_retail --xlsx Online Retail.xlsx \
        --landing data/real_retail/landing --warehouse data/real_retail/warehouse
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path


def convert(xlsx_path: str | Path, landing_dir: str | Path) -> dict:
    """Convert the UCI xlsx into landing CSVs; return source stats."""
    import pandas as pd

    df = pd.read_excel(xlsx_path, dtype={"InvoiceNo": str,
                                         "StockCode": str,
                                         "CustomerID": str})
    landing = Path(landing_dir)
    for sub in ("orders", "order_items", "customers", "products"):
        (landing / sub).mkdir(parents=True, exist_ok=True)

    # Real-data quirk found on first contact: alongside 'C'-prefixed
    # cancellations there are 'A'-prefixed manual adjustments
    # (e.g. A563185, the dataset's bad-debt rows). Both are stripped to
    # the numeric invoice id and kept as their own status, rather than
    # crashing the conversion — or silently dropping them.
    df["is_cancel"] = df["InvoiceNo"].str.startswith("C")
    df["is_adjust"] = df["InvoiceNo"].str.startswith("A")
    df["order_id"] = (df["InvoiceNo"].str.replace(r"^[CA]", "", regex=True)
                      .astype("int64"))
    df["line_total"] = (df["Quantity"] * df["UnitPrice"]).round(2)

    # Products: surrogate ids in sorted StockCode order + audit map.
    codes = sorted(df["StockCode"].dropna().unique())
    code_to_id = {c: i + 1 for i, c in enumerate(codes)}
    desc = (df.dropna(subset=["StockCode"])
            .groupby("StockCode")["Description"].first())
    with (landing / "products" / "products.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["product_id", "product_name", "category"])
        for c in codes:
            w.writerow([code_to_id[c], str(desc.get(c, ""))[:120], "Retail"])
    # The audit map lives at the landing ROOT, not inside products/:
    # every CSV inside a landing table directory is ingested as data.
    with (landing / "_stockcode_map.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["stock_code", "product_id"])
        for c in codes:
            w.writerow([c, code_to_id[c]])

    # Customers: real ids only; the dataset has no names/emails.
    cust = df.dropna(subset=["CustomerID"]).copy()
    cust["customer_id"] = cust["CustomerID"].astype(float).astype("int64")
    country = cust.groupby("customer_id")["Country"].agg(
        lambda s: Counter(s.dropna()).most_common(1)[0][0] if s.notna().any()
        else "")
    with (landing / "customers" / "customers.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["customer_id", "customer_name", "email", "country",
                    "signup_date"])
        for cid in sorted(country.index):
            w.writerow([int(cid), f"Customer {int(cid)}", "",
                        country[cid], ""])

    # Orders: one row per invoice, split into monthly landing files.
    df["customer_cell"] = df["CustomerID"].astype(float)
    orders = (df.groupby("InvoiceNo")
              .agg(order_id=("order_id", "first"),
                   customer_id=("customer_cell", "first"),
                   order_ts=("InvoiceDate", "min"),
                   is_cancel=("is_cancel", "first"),
                   is_adjust=("is_adjust", "first"),
                   total_amount=("line_total", "sum"))
              .reset_index(drop=True))
    orders["total_amount"] = orders["total_amount"].round(2)
    orders["status"] = "completed"
    orders.loc[orders["is_cancel"], "status"] = "cancelled"
    orders.loc[orders["is_adjust"], "status"] = "adjustment"
    orders["month"] = orders["order_ts"].dt.strftime("%Y-%m")
    row_no = 0
    for month, grp in orders.groupby("month"):
        with (landing / "orders" / f"orders_{month}.csv").open(
                "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["order_id", "customer_id", "order_ts", "status",
                        "total_amount", "source_row_no"])
            for _, r in grp.iterrows():
                row_no += 1
                cid = ("" if pd.isna(r["customer_id"])
                       else int(r["customer_id"]))
                w.writerow([int(r["order_id"]), cid,
                            r["order_ts"].strftime("%Y-%m-%d %H:%M:%S"),
                            r["status"], f"{r['total_amount']:.2f}", row_no])

    # Items: one row per source line.
    df["product_id"] = df["StockCode"].map(code_to_id)
    with (landing / "order_items" / "order_items.csv").open(
            "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["item_id", "order_id", "product_id", "quantity",
                    "unit_price"])
        for i, (_, r) in enumerate(df.iterrows(), start=1):
            w.writerow([i, int(r["order_id"]), int(r["product_id"]),
                        int(r["Quantity"]), f"{r['UnitPrice']:.2f}"])

    return {
        "source_lines": int(len(df)),
        "invoices": int(len(orders)),
        "cancel_invoices": int(orders["is_cancel"].sum()),
        "adjust_invoices": int(orders["is_adjust"].sum()),
        "lines_without_customer": int(df["CustomerID"].isna().sum()),
        "orders_without_customer": int(orders["customer_id"].isna().sum()),
        "negative_total_orders": int((orders["total_amount"] < 0).sum()),
        "customers": int(len(country)),
        "products": int(len(codes)),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--xlsx", required=True)
    ap.add_argument("--landing", default="data/real_retail/landing")
    ap.add_argument("--warehouse", default="data/real_retail/warehouse")
    args = ap.parse_args()

    stats = convert(args.xlsx, args.landing)

    from pyspark.sql import functions as F

    from lakehouse.pipeline import _paths, run_pipeline
    from lakehouse.reconcile import reconcile
    from lakehouse.spark_session import get_spark

    spark = get_spark("lakehouse-real-retail")
    try:
        counts = run_pipeline(spark, args.landing, args.warehouse)
        report = reconcile(spark, args.landing, args.warehouse)
        p = _paths(args.landing, args.warehouse)
        q = spark.read.format("delta").load(p["quarantine"])
        by_rule = {r["rule"]: r["n"] for r in (
            q.withColumn("rule", F.explode("dq_failures"))
            .groupBy("rule").agg(F.count("*").alias("n")).collect())}
        orphans = spark.read.format("delta").load(p["gold_orphans"]).count()
    finally:
        spark.stop()
    out = {"source": stats, "pipeline_counts": counts,
           "quarantine_by_rule": by_rule, "gold_orphans": orphans,
           "reconciliation_ok": report["ok"],
           "reconciliation_layers": report["layers"]}
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
