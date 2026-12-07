"""Phase-4 benchmark: Gold full rebuild vs per-order incremental refresh.

Question (from the Phase-4 review): `build_gold` rewrote the entire
One Big Table on every run — including after a single day's batch.
What do the two incremental paths actually save — per-order
delete+append (`build_gold_incremental`) and partition overwrite via
replaceWhere (`build_gold_partition_refresh`)? Measured answer: at
this scale, nothing — both are slower than the rebuild, per-order
catastrophically so. The bench exists to keep that on the record.

Method, same hygiene as Phase 3: one warmup full build discarded,
then median of 3 timed runs per path on the same warehouse; a Gold
checksum (rows, sum of line_total, distinct-order sum of total_amount)
is asserted identical after every run, so a "faster" path that changes
the table fails the bench. Wall time on a 2-core sandbox is reported
as measured, whatever it says.

Usage: python -m lakehouse.phase4_bench [--out benchmarks/phase4]
Writes <out>/gold_refresh.json and prints it.
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.generate_data import generate_all
from lakehouse.pipeline import (
    _paths,
    build_gold,
    build_gold_incremental,
    build_gold_partition_refresh,
    run_pipeline,
)
from lakehouse.spark_session import get_spark

ROOT = Path(__file__).resolve().parents[2]


def _checksum(spark, path):
    df = spark.read.format("delta").load(path)
    agg = df.agg(F.count("*").alias("n"),
                 F.round(F.sum("line_total"), 2).alias("amt")).collect()[0]
    distinct = (df.select("order_id", "total_amount")
                .dropDuplicates(["order_id"])
                .agg(F.round(F.sum("total_amount"), 2).alias("amt"))
                .collect()[0])
    return agg["n"], float(agg["amt"]), float(distinct["amt"])


def _timed(fn, runs=3):
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        times.append(round(time.perf_counter() - t0, 2))
    return {"runs_s": times, "median_s": statistics.median(times)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", default="benchmarks/phase4")
    ap.add_argument("--work", default="data/phase4_bench")
    args = ap.parse_args()
    out_dir = ROOT / args.out
    out_dir.mkdir(parents=True, exist_ok=True)
    work = ROOT / args.work
    raw, wh = work / "raw", work / "warehouse"

    generate_all(raw, seed=42, n_days=5, orders_per_day=40_000,
                 n_customers=5_000, n_products=500, anomaly_rate=0.005,
                 delta_updates=0, delta_inserts=0)
    spark = get_spark("phase4-bench")
    try:
        p = _paths(raw, wh)
        counts = run_pipeline(spark, raw, wh)
        base_checksum = _checksum(spark, p["gold_obt"])

        # The refresh set: one full day of orders (the newest date in
        # Silver) — the steady-state batch shape.
        silver = spark.read.format("delta").load(p["silver_orders"])
        last_day = silver.agg(F.max(F.to_date("order_ts")).alias("d")) \
            .collect()[0]["d"]
        day_ids = [r["order_id"] for r in (
            silver.filter(F.to_date("order_ts") == last_day)
            .select("order_id").collect())]

        build_gold(spark, p)  # warmup, discarded
        assert _checksum(spark, p["gold_obt"]) == base_checksum
        full = _timed(lambda: build_gold(spark, p))
        assert _checksum(spark, p["gold_obt"]) == base_checksum

        incr = _timed(lambda: build_gold_incremental(spark, p, day_ids))
        assert _checksum(spark, p["gold_obt"]) == base_checksum

        part = _timed(lambda: build_gold_partition_refresh(
            spark, p, [str(last_day)]))
        assert _checksum(spark, p["gold_obt"]) == base_checksum

        result = {
            "dataset": {"silver_orders": counts["silver_orders"],
                        "gold_rows": counts["gold_obt"],
                        "refresh_orders_one_day": len(day_ids)},
            "full_rebuild": full,
            "incremental_refresh_per_order": incr,
            "partition_refresh_replaceWhere": part,
            "checksum_gate": "identical after warmup, full, per-order "
                             "incremental and partition-refresh runs",
            "note": "Wall time is the 2-core sandbox measurement as-is. "
                    "The per-order delete+append path is SLOWER than "
                    "the full rebuild at day grain (Delta deletes "
                    "rewrite every file they touch); the partition "
                    "refresh (replaceWhere on order_date) is the "
                    "production-shaped path and the one the Airflow "
                    "job ships.",
        }
        print(json.dumps(result, indent=2))
        (out_dir / "gold_refresh.json").write_text(
            json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
