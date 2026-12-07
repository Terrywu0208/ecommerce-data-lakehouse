"""MERGE A/B, re-run with corrected methodology (round-1 review fix).

The Phase 3 MERGE comparison was quoted as "scan time halved
(11,330 -> 5,313 ms)" — that was the favourable run of an n=2,
no-warmup, fresh-session-per-run pair (the other run was
6,230 -> 4,575 ms), and its correctness gate took the first variant's
own output as the expected value. This runner fixes all three:

- one warm Spark session for the whole comparison;
- one warmup merge (plain, on a throwaway copy) discarded;
- 5 timed rounds, variants interleaved (order rotates each round);
- the expected post-merge checksum is computed *independently* from
  the base table plus the feed (old amounts of updated ids are read
  from the base before any merge runs), never from a variant's output;
- every run is reported; summaries are median + range.

Usage: python -m lakehouse.merge_ab2 [--rounds 5]
Output: data/phase3/merge-ab-v2.json
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from datetime import date

from pyspark.sql import functions as F

from lakehouse.gen_phase2 import write_partition_feed
from lakehouse.phase3_bench import RAW, ROOT, WH, _orders_checksum
from lakehouse.pipeline import apply_delta_merge, clean_delta_feed
from lakehouse.spark_session import get_spark


def _median_range(values: list[float]) -> dict:
    return {"median": round(statistics.median(values), 2),
            "min": round(min(values), 2), "max": round(max(values), 2),
            "runs": [round(v, 2) for v in values]}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rounds", type=int, default=5)
    args = ap.parse_args()

    feed_gt = write_partition_feed(RAW, date(2024, 3, 11), 10_000, 10_000,
                                   seed=321)
    base_path = str(WH / "silver_part" / "orders")
    spark = get_spark("p3-merge-ab-v2", driver_memory="2g")
    try:
        base = spark.read.format("delta").load(base_path)
        base_check = _orders_checksum(spark, base_path)
        feed = clean_delta_feed(spark, feed_gt["file"]) \
            .withColumn("order_date", F.to_date("order_ts"))
        feed.cache()
        feed_n = feed.count()

        # Independent ground truth for the post-merge state.
        update_ids = feed_gt["update_order_ids"]
        old = (base.filter(F.col("order_id").isin(update_ids))
               .agg(F.round(F.sum("total_amount"), 2).alias("amt"))
               .collect()[0]["amt"])
        feed_sum = feed.agg(F.round(F.sum("total_amount"), 2)
                            .alias("amt")).collect()[0]["amt"]
        expected = {
            "rows": base_check["rows"] + feed_gt["inserts"],
            "distinct_order_id": base_check["distinct_order_id"]
            + feed_gt["inserts"],
            "sum_total_amount": round(
                base_check["sum_total_amount"] - float(old) + float(feed_sum), 2),
        }

        def fresh_copy(name: str) -> str:
            dst = str(ROOT / "merge2" / name)
            (base.write.format("delta").mode("overwrite")
             .partitionBy("order_date").save(dst))
            return dst

        def run_variant(variant: str, tag: str) -> dict:
            dst = fresh_copy(tag)
            t0 = time.perf_counter()
            if variant == "plain":
                metrics = apply_delta_merge(spark, dst, feed)
            else:
                metrics = apply_delta_merge(spark, dst, feed,
                                            partition_col="order_date")
            secs = time.perf_counter() - t0
            got = _orders_checksum(spark, dst)
            assert got == expected, f"{variant}/{tag}: {got} != {expected}"
            return {"seconds": secs, "metrics": metrics}

        # Warmup: one plain merge on a throwaway copy, discarded.
        run_variant("plain", "warmup")

        data: dict[str, list[dict]] = {"plain": [], "predicate": []}
        for r in range(args.rounds):
            order = ["plain", "predicate"] if r % 2 == 0 \
                else ["predicate", "plain"]
            for variant in order:
                data[variant].append(run_variant(variant, f"{variant}-{r}"))

        results = {"feed_rows": feed_n, "expected_checksum": expected,
                   "base_checksum": base_check, "variants": {}}
        for variant, runs_ in data.items():
            results["variants"][variant] = {
                "wall_seconds": _median_range([x["seconds"] for x in runs_]),
                "scan_time_ms": _median_range(
                    [x["metrics"].get("scanTimeMs", 0) for x in runs_]),
                "execution_time_ms": _median_range(
                    [x["metrics"].get("executionTimeMs", 0) for x in runs_]),
                "rows_copied": [x["metrics"].get("numTargetRowsCopied")
                                for x in runs_],
            }
        out = ROOT / "merge-ab-v2.json"
        out.write_text(json.dumps(results, indent=2, default=str))
        print(json.dumps(results, indent=2, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
