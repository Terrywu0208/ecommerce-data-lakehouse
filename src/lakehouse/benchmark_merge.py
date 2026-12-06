"""Benchmark: Delta MERGE upsert vs full-overwrite for an incremental feed.

Both strategies apply the same next-day delta feed (updates + inserts) to a
copy of the same Silver orders table:

  * MERGE     — DeltaTable.merge keyed on order_id (whenMatchedUpdateAll /
                whenNotMatchedInsertAll)
  * OVERWRITE — recompute the full table (old rows anti-joined with the
                delta, unioned with the delta) and write it with
                mode("overwrite")

Each strategy runs twice on a fresh copy of the target; the reported number
is the median wall time. Correctness is verified afterwards: identical row
counts, no duplicate order_ids, and a checksum over (order_id, total_amount)
must match between the two results.

Writes benchmarks/results.md with the measured numbers and methodology.
"""

from __future__ import annotations

import argparse
import glob
import platform
import statistics
import time
from pathlib import Path

import pyspark
from pyspark.sql import functions as F

from lakehouse.pipeline import apply_delta_merge, clean_delta_feed
from lakehouse.spark_session import get_spark


def _fresh_copy(spark, src_path: str, dst_path: str) -> None:
    (spark.read.format("delta").load(src_path)
     .write.format("delta").mode("overwrite").save(dst_path))


def _checksum(spark, path: str) -> tuple[int, int, float]:
    df = spark.read.format("delta").load(path)
    agg = df.agg(F.count("*").alias("n"),
                 F.countDistinct("order_id").alias("distinct_ids"),
                 F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
    return agg["n"], agg["distinct_ids"], float(agg["amt"])


def run_benchmark(raw_dir: str, warehouse_dir: str, bench_dir: str,
                  results_md: str, runs: int = 2) -> dict:
    spark = get_spark("lakehouse-benchmark")
    silver_path = str(Path(warehouse_dir) / "silver" / "orders")
    delta_files = sorted(glob.glob(str(Path(raw_dir) / "orders_delta" / "*.csv")))
    assert delta_files, "no delta feed found; run generate_data first"
    delta = clean_delta_feed(spark, delta_files[0])
    n_delta = delta.count()
    n_silver = spark.read.format("delta").load(silver_path).count()

    merge_path = str(Path(bench_dir) / "merge_target")
    ow_path = str(Path(bench_dir) / "overwrite_target")

    merge_times, overwrite_times, merge_metrics = [], [], {}
    for _ in range(runs):
        _fresh_copy(spark, silver_path, merge_path)
        t0 = time.perf_counter()
        merge_metrics = apply_delta_merge(spark, merge_path, delta)
        merge_times.append(time.perf_counter() - t0)

        _fresh_copy(spark, silver_path, ow_path)
        delta_ids = delta.select("order_id")
        base = spark.read.format("delta").load(ow_path)
        full = base.join(delta_ids, "order_id", "left_anti").unionByName(delta)
        t0 = time.perf_counter()
        full.write.format("delta").mode("overwrite").save(ow_path)
        overwrite_times.append(time.perf_counter() - t0)

    m = _checksum(spark, merge_path)
    o = _checksum(spark, ow_path)
    assert m == o, f"result mismatch: merge={m} overwrite={o}"
    assert m[0] == m[1], "duplicate order_ids after MERGE"

    result = {
        "silver_rows": n_silver, "delta_rows": n_delta,
        "final_rows": m[0],
        "merge_median_s": statistics.median(merge_times),
        "overwrite_median_s": statistics.median(overwrite_times),
        "merge_times": merge_times, "overwrite_times": overwrite_times,
        "merge_metrics": merge_metrics,
    }
    spark.stop()

    speedup = result["overwrite_median_s"] / result["merge_median_s"]
    md = f"""# Benchmark results — incremental upsert: Delta MERGE vs full overwrite

All numbers below come from an actual run of
`python -m lakehouse.benchmark_merge` in this sandbox. Nothing is estimated.

## Setup

| Item | Value |
|---|---|
| Silver orders table (target) | {result['silver_rows']:,} rows |
| Delta feed (next-day file) | {result['delta_rows']:,} rows (updates + inserts, see ground_truth.json) |
| Final table after applying feed | {result['final_rows']:,} rows |
| Spark | {pyspark.__version__} local[2], driver memory 1500m, shuffle partitions 4 |
| Delta Lake | delta-spark 3.2.0 |
| Java | Temurin 17 (reused from llmops-repro infra) |
| Hardware | Sandbox VM, 4 vCPU shared (1.5 CPU effective quota), ~6.4 GB RAM cgroup limit |
| OS / Python | {platform.platform()} / Python {platform.python_version()} |
| Repetitions | {runs} runs per strategy, median reported |

## Results

| Strategy | Run times (s) | Median (s) |
|---|---|---|
| Delta MERGE upsert (key: order_id) | {", ".join(f"{t:.2f}" for t in merge_times)} | **{result['merge_median_s']:.2f}** |
| Full overwrite (recompute + rewrite whole table) | {", ".join(f"{t:.2f}" for t in overwrite_times)} | **{result['overwrite_median_s']:.2f}** |

MERGE took **{1/speedup:.2f}x** the median wall time of full overwrite
(equivalently, MERGE ran at {speedup:.2f}x the speed of overwrite).

MERGE operation metrics reported by Delta Lake for the last run:
`{merge_metrics}`

## Methodology

- Both strategies start from a fresh copy of the identical Silver table and
  apply the identical, already-cleaned delta feed.
- The overwrite baseline recomputes the full result set (existing rows
  anti-joined against the delta's order_ids, unioned with the delta) and
  rewrites the entire table — the honest equivalent of a nightly full reload.
- Wall time is `time.perf_counter()` around the write/merge action only;
  table-copy setup is excluded.
- Correctness gate: after both runs, row count, distinct order_id count and
  `sum(total_amount)` must be identical between the two results, and the
  MERGE result must contain no duplicate order_ids. The benchmark asserts
  this and fails otherwise.

## Reading the result

Check `numTargetRowsCopied` in the MERGE metrics above: if the updated keys
are spread across most of the table's data files, MERGE rewrites nearly the
whole table and pays a join on top, and full overwrite can win — especially
at small scale. MERGE's structural advantage (rewriting only files that
contain matched rows) needs a table partitioned/clustered so updates touch
a small fraction of files, and enough scale for the avoided rewrite to
dwarf the join cost.

## Caveats

- Single-node local Spark on a shared, throttled sandbox CPU: absolute times
  are not comparable to a Databricks cluster. The MERGE/overwrite ratio on
  the same data and machine is the meaningful figure.
- Run-to-run variance is large (first run of each strategy includes JVM/JIT
  warm-up); medians are reported, and every run is shown.
"""
    Path(results_md).parent.mkdir(parents=True, exist_ok=True)
    Path(results_md).write_text(md)
    print(md)
    return result


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw", default="data/raw")
    ap.add_argument("--warehouse", default="data/warehouse")
    ap.add_argument("--bench-dir", default="data/bench")
    ap.add_argument("--results", default="benchmarks/results.md")
    ap.add_argument("--runs", type=int, default=2)
    args = ap.parse_args()
    run_benchmark(args.raw, args.warehouse, args.bench_dir, args.results,
                  runs=args.runs)


if __name__ == "__main__":
    main()
