"""Scale-crossover test for the Phase 3 BI bytes-scanned claims.

The performance reviewer asked the obvious question: at 3.9M rows the
whole Gold table is ~39 MB of scanned columns, every query sits at the
~1 s local-Spark floor, and the 6.7x / 8.5x bytes wins never convert
into time. This bench tests whether they convert at 10x scale:

- Gold is unioned with itself 10 times with shifted keys
  (order_id + 10M*k, customer_id + 50k*k, order_date + 20*k days)
  -> ~39.4M rows, 200 days, 500k customers.
- The same three layouts are built: unpartitioned, partitioned by
  order_date, ZORDER(customer_id) with OPTIMIZE maxFileSize=16 MB.
- Q1 (3-day revenue) and Q2 (per-customer lookup, 20 customers sampled
  across the id range) run 5x each per layout, interleaved across
  layouts in one warm session, with the event log on: bytes read
  (input metrics in each query's window) and wall time are both
  reported as median + range.
- Correctness: Q1/Q2 results must be identical across layouts
  (the 10x replication scales the expected aggregates by exactly 10
  for Q1 dates in the base range only if the shifted copies do not
  overlap it — they do not: copies start +20 days out; Q2 customers
  are sampled from the base id range, whose rows exist only in copy 0,
  so Q2 results must equal the 1x results exactly).

Usage: python -m lakehouse.crossover_bench [--build] [--runs 5]
Output: data/phase3/crossover/crossover.json
"""

from __future__ import annotations

import argparse
import json
import statistics
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse import eventlog
from lakehouse.phase3_bench import LOG_ROOT, ROOT, WH, _eventlog_conf
from lakehouse.pipeline import _paths
from lakehouse.spark_session import get_spark

XROOT = ROOT / "crossover"
CUSTOMERS = [1 + 2500 * i for i in range(20)]  # spread over 1..50,000


def _stats(values):
    return {"median": round(statistics.median(values), 2),
            "min": round(min(values), 2), "max": round(max(values), 2),
            "runs": [round(v, 2) for v in values]}


def build(spark) -> dict[str, str]:
    p = _paths(ROOT / "raw", WH)
    gold = spark.read.format("delta").load(p["gold_obt"])
    copies = []
    for k in range(10):
        copies.append(gold.select(
            (F.col("order_id") + 10_000_000 * k).alias("order_id"),
            F.col("order_ts"),
            # the Phase 3 baseline Gold build has no order_date column;
            # derive it from order_ts (build_gold's definition).
            F.expr(f"date_add(to_date(order_ts), {20 * k})")
            .alias("order_date"),
            F.col("status"), F.col("total_amount"),
            (F.col("customer_id") + 50_000 * k).alias("customer_id"),
            # Phase 4 removed customer_name from Gold (PII); the bench
            # copies carry the pseudonymous customer_key instead.
            F.col("customer_key"), F.col("country"), F.col("item_id"),
            F.col("product_id"), F.col("product_name"), F.col("category"),
            F.col("quantity"), F.col("unit_price"), F.col("line_total")))
    big = copies[0]
    for c in copies[1:]:
        big = big.unionByName(c)
    paths = {"unpartitioned": str(XROOT / "gold_unpart"),
             "partitioned": str(XROOT / "gold_part"),
             "zorder16": str(XROOT / "gold_zorder16")}
    big.write.format("delta").mode("overwrite").save(paths["unpartitioned"])
    (big.write.format("delta").mode("overwrite")
     .partitionBy("order_date").save(paths["partitioned"]))
    big.write.format("delta").mode("overwrite").save(paths["zorder16"])
    DeltaTable.forPath(spark, paths["zorder16"]).optimize() \
        .executeZOrderBy("customer_id")
    n = spark.read.format("delta").load(paths["unpartitioned"]).count()
    return {**paths, "_rows": n}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--build", action="store_true")
    ap.add_argument("--runs", type=int, default=5)
    args = ap.parse_args()

    spark = get_spark(
        "p3-crossover", driver_memory="2g",
        extra_conf={**_eventlog_conf("crossover"),
                    "spark.databricks.delta.optimize.maxFileSize":
                    str(16 * 1024 * 1024)})
    try:
        paths_file = XROOT / "paths.json"
        if args.build or not paths_file.exists():
            XROOT.mkdir(parents=True, exist_ok=True)
            info = build(spark)
            paths_file.write_text(json.dumps(info, indent=2))
        info = json.loads(paths_file.read_text())
        layouts = {k: info[k] for k in
                   ("unpartitioned", "partitioned", "zorder16")}
        dfs = {k: spark.read.format("delta").load(v)
               for k, v in layouts.items()}

        def q1(df):
            f = df.filter((F.col("order_ts") >= "2024-03-10")
                          & (F.col("order_ts") < "2024-03-13"))
            return sorted((str(r[0]), round(float(r[1]), 2)) for r in
                          f.groupBy(F.to_date("order_ts").alias("d"))
                          .agg(F.sum("line_total").alias("rev")).collect())

        def q2(df):
            out = {}
            for cid in CUSTOMERS:
                r = (df.filter(F.col("customer_id") == cid)
                     .agg(F.count("*").alias("n"),
                          F.round(F.sum("line_total"), 2).alias("rev"))
                     .collect()[0])
                out[cid] = (r["n"], float(r["rev"]))
            return out

        raw = run_timed(spark, dfs, q1, q2, args.runs)
        # Event-log byte attribution must happen after the session
        # stops: the in-progress log file is not flushed while the
        # application runs (a first version of this bench read it live
        # and got 0 bytes everywhere).
        spark.stop()
        spark = None
        results = {"rows": info["_rows"], "layouts": {}}
        for name, s in raw["samples"].items():
            entry = {}
            for qname in ("q1", "q2"):
                mbs = []
                for (a, b) in s[f"{qname}_windows"]:
                    agg = eventlog.stages_in_window(
                        LOG_ROOT / "crossover", a, b)
                    mbs.append(agg["input_bytes"] / 1e6)
                entry[f"{qname}_seconds"] = _stats(s[f"{qname}_s"])
                entry[f"{qname}_input_mb"] = _stats(mbs)
            results["layouts"][name] = entry
        results["q1_result"] = raw["q1_result"]
        results["q2_result"] = raw["q2_result"]
        (XROOT / "crossover.json").write_text(
            json.dumps(results, indent=2, default=str))
        print(json.dumps(results, indent=2, default=str))
    finally:
        if spark is not None:
            spark.stop()


def run_timed(spark, dfs, q1, q2, runs: int) -> dict:
    """Interleaved timed runs; returns raw seconds + time windows.

    Byte attribution from the event log happens in main() after the
    session stops (the log is not flushed mid-run).
    """
    samples = {k: {"q1_s": [], "q1_windows": [], "q2_s": [], "q2_windows": []}
               for k in dfs}
    q1_results, q2_results = {}, {}
    for df in dfs.values():  # warmup, discarded
        q1(df)
        q2(df)
    names = list(dfs)
    for r in range(runs):
        # Rotate the layout order each round so no layout systematically
        # runs first (cache/order bias), as in merge_ab2.
        order = names[r % len(names):] + names[:r % len(names)]
        round_results = {}
        for name in order:
            df = dfs[name]
            for qname, qfn in (("q1", q1), ("q2", q2)):
                start_ms = int(time.time() * 1000)
                t0 = time.perf_counter()
                res = qfn(df)
                secs = time.perf_counter() - t0
                end_ms = int(time.time() * 1000)
                samples[name][f"{qname}_s"].append(secs)
                samples[name][f"{qname}_windows"].append((start_ms, end_ms))
                round_results[(qname, name)] = res
                if qname == "q1":
                    q1_results[name] = res
                else:
                    q2_results[name] = res
        # Assert result equality in EVERY round, not only after the last
        # one (round-2 review fix).
        for qname in ("q1", "q2"):
            base = round_results[(qname, names[0])]
            for name in names[1:]:
                assert round_results[(qname, name)] == base, (
                    f"{qname} results differ across layouts in round {r}")
    return {"samples": samples, "q1_result": q1_results["unpartitioned"],
            "q2_result": {str(k): v for k, v in
                          q2_results["unpartitioned"].items()}}


if __name__ == "__main__":
    main()
