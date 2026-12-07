"""Phase 2 benchmark runner (Spark/Delta side).

Subcommands, each writing a JSON evidence file under data/phase2/:

  partitioned  scenario 1: partitioned MERGE vs full overwrite at ~1M rows
               (plus an unpartitioned control at the same scale)
  skew         scenario 5: hot-key aggregation, AQE off / on / salted
  compaction   scenario 6: 50 micro-batch appends, OPTIMIZE + VACUUM
  s3           scenario 7: MinIO/S3A Delta write/read smoke test
  functional   scenario 2 support: CDC apply metrics at Phase 1 scale +
               reconciliation report on the Phase 1 warehouse

All numbers printed and saved come from the actual run. Sequential only:
one Spark session per subcommand.
"""

from __future__ import annotations

import argparse
import glob
import json
import statistics
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.backfill import build_silver_partitioned
from lakehouse.pipeline import (
    ITEMS_SCHEMA,
    ORDERS_SCHEMA,
    _read_csv,
    apply_delta_merge,
    clean_delta_feed,
)
from lakehouse.spark_session import get_spark

OUT = Path("data/phase2")


def _save(name: str, payload: dict) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / name).write_text(json.dumps(payload, indent=2, default=str))
    print(json.dumps(payload, indent=2, default=str))


def _checksum(spark, path: str):
    df = spark.read.format("delta").load(path)
    agg = df.agg(F.count("*").alias("n"),
                 F.countDistinct("order_id").alias("d"),
                 F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
    return agg["n"], agg["d"], float(agg["amt"])


# ---------------------------------------------------------------- scenario 1
def bench_partitioned(raw: str, wh: str, runs: int = 2,
                      unpartitioned: bool = True) -> dict:
    spark = get_spark("p2-partitioned", driver_memory="2g")
    raw_p, wh_p = Path(raw), Path(wh)
    bronze_path = str(wh_p / "bronze" / "orders")
    silver_part = str(wh_p / "silver_part" / "orders")
    silver_unpart = str(wh_p / "silver_unpart" / "orders")

    bronze = (_read_csv(spark, str(raw_p / "orders"), ORDERS_SCHEMA)
              .withColumn("_source_file", F.input_file_name())
              .withColumn("_ingested_at", F.current_timestamp()))
    bronze.write.format("delta").mode("overwrite").save(bronze_path)
    n_bronze = bronze.count()

    counts = build_silver_partitioned(spark, bronze_path, silver_part)
    if unpartitioned:
        from lakehouse import dq
        typed = (spark.read.format("delta").load(bronze_path)
                 .withColumn("order_ts", F.to_timestamp("order_ts"))
                 .drop("_source_file", "_ingested_at"))
        silver_df, _ = dq.apply_rules(typed)
        silver_df.write.format("delta").mode("overwrite").save(silver_unpart)

    feed_file = sorted(glob.glob(str(raw_p / "orders_delta_partition" / "*.csv")))[0]
    feed = clean_delta_feed(spark, feed_file)
    n_feed = feed.count()
    # the partitioned Silver carries order_date; the feed gets the same
    # column derived from order_ts so MERGE/union see identical schemas
    feed_p = feed.withColumn("order_date", F.to_date("order_ts"))

    def fresh_copy(src: str, dst: str, partitioned: bool) -> None:
        w = spark.read.format("delta").load(src).write.format("delta") \
            .mode("overwrite")
        if partitioned:
            w = w.partitionBy("order_date")
        w.save(dst)

    def timed_merge(src: str, dst: str, partitioned: bool):
        fresh_copy(src, dst, partitioned)
        t0 = time.perf_counter()
        metrics = apply_delta_merge(spark, dst, feed_p if partitioned else feed)
        return time.perf_counter() - t0, metrics

    def timed_overwrite(src: str, dst: str, partitioned: bool):
        fresh_copy(src, dst, partitioned)
        f = feed_p if partitioned else feed
        base = spark.read.format("delta").load(dst)
        full = base.join(f.select("order_id"), "order_id",
                         "left_anti").unionByName(f)
        t0 = time.perf_counter()
        w = full.write.format("delta").mode("overwrite")
        if partitioned:
            w = w.partitionBy("order_date")
        w.save(dst)
        return time.perf_counter() - t0

    result = {"bronze_rows": n_bronze, "silver": counts, "feed_rows": n_feed,
              "runs": runs, "strategies": {}}
    for label, src, partitioned in [
            ("partitioned", silver_part, True),
            ("unpartitioned", silver_unpart, False)]:
        if label == "unpartitioned" and not unpartitioned:
            continue
        mp = str(wh_p / f"bench_{label}_merge")
        op = str(wh_p / f"bench_{label}_overwrite")
        m_times, o_times, metrics = [], [], {}
        for _ in range(runs):
            t, metrics = timed_merge(src, mp, partitioned)
            m_times.append(t)
            o_times.append(timed_overwrite(src, op, partitioned))
        chk_m, chk_o = _checksum(spark, mp), _checksum(spark, op)
        assert chk_m == chk_o, f"{label}: merge {chk_m} != overwrite {chk_o}"
        result["strategies"][label] = {
            "merge_times_s": m_times,
            "merge_median_s": statistics.median(m_times),
            "overwrite_times_s": o_times,
            "overwrite_median_s": statistics.median(o_times),
            "merge_metrics": metrics,
            "final_checksum": chk_m,
        }
    spark.stop()
    _save("scenario1.json", result)
    return result


# ---------------------------------------------------------------- scenario 5
def bench_skew(items_csv: str, runs: int = 2) -> dict:
    spark = get_spark("p2-skew", driver_memory="2g")
    items = _read_csv(spark, items_csv, ITEMS_SCHEMA)
    n_items = items.count()

    def partition_profile(df, keys, nparts=8):
        rep = df.repartition(nparts, *[F.col(k) for k in keys])
        per = (rep.withColumn("__p", F.spark_partition_id())
               .groupBy("__p").count().collect())
        sizes = sorted(r["count"] for r in per)
        med = statistics.median(sizes)
        return {"partitions": len(sizes), "max_rows": sizes[-1],
                "median_rows": med, "max_over_median": sizes[-1] / med}

    def timed(fn):
        ts = []
        for _ in range(runs):
            t0 = time.perf_counter()
            fn()
            ts.append(time.perf_counter() - t0)
        return ts

    def agg_plain():
        return (items.groupBy("product_id")
                .agg(F.sum(F.col("quantity") * F.col("unit_price"))
                     .alias("revenue"), F.count("*").alias("n"))
                .collect())

    def agg_salted():
        salted = items.withColumn("salt", (F.rand(42) * 16).cast("int"))
        phase1 = (salted.groupBy("product_id", "salt")
                  .agg(F.sum(F.col("quantity") * F.col("unit_price"))
                       .alias("revenue"), F.count("*").alias("n")))
        return (phase1.groupBy("product_id")
                .agg(F.sum("revenue").alias("revenue"), F.sum("n").alias("n"))
                .collect())

    result = {"items_rows": n_items, "runs": runs, "configs": {}}
    plain_profile = partition_profile(items, ["product_id"])
    salted_items = items.withColumn("salt", (F.rand(42) * 16).cast("int"))
    salted_profile = partition_profile(salted_items, ["product_id", "salt"])

    totals = {}
    for label, aqe, fn in [("aqe_off", "false", agg_plain),
                           ("aqe_on", "true", agg_plain),
                           ("aqe_on_salted", "true", agg_salted)]:
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        rows_holder = {}

        def run(fn=fn, holder=rows_holder):
            holder["rows"] = fn()
        ts = timed(run)
        rows = rows_holder["rows"]
        totals[label] = round(sum(r["revenue"] for r in rows), 2)
        result["configs"][label] = {
            "times_s": ts, "median_s": statistics.median(ts),
            "groups": len(rows),
            "total_revenue": totals[label],
        }
    assert len(set(totals.values())) == 1, f"revenue mismatch: {totals}"
    result["partition_profile_unsalted"] = plain_profile
    result["partition_profile_salted"] = salted_profile
    spark.stop()
    _save("scenario5.json", result)
    return result


# ---------------------------------------------------------------- scenario 6
def bench_compaction(micro_dir: str, table: str, runs: int = 2) -> dict:
    spark = get_spark("p2-compaction", driver_memory="1500m",
                      extra_conf={
                          "spark.databricks.delta.retentionDurationCheck.enabled":
                          "false"})
    files = sorted(glob.glob(str(Path(micro_dir) / "micro_*.csv")))
    assert files, "no micro batches found"

    def load(f):
        return (_read_csv(spark, f, ORDERS_SCHEMA)
                .withColumn("order_ts", F.to_timestamp("order_ts")))

    load(files[0]).write.format("delta").mode("overwrite").save(table)
    for f in files[1:]:
        load(f).write.format("delta").mode("append").save(table)

    def n_data_files() -> int:
        return len([p for p in Path(table).rglob("*.parquet")])

    def scan_time() -> float:
        df = spark.read.format("delta").load(table)
        ts = []
        for _ in range(runs):
            t0 = time.perf_counter()
            df.filter((F.col("status") == "paid")
                      & (F.col("total_amount") > 500)) \
              .agg(F.count("*"), F.sum("total_amount")).collect()
            ts.append(time.perf_counter() - t0)
        return statistics.median(ts)

    n_rows = spark.read.format("delta").load(table).count()
    before = {"data_files": n_data_files(), "scan_median_s": scan_time()}
    dt = DeltaTable.forPath(spark, table)
    t0 = time.perf_counter()
    dt.optimize().executeCompaction()
    optimize_s = time.perf_counter() - t0
    after_opt_files = n_data_files()
    t0 = time.perf_counter()
    # vacuum(0) = 0-hour retention: throwaway-benchmark ONLY. It deletes
    # every superseded file immediately and destroys time travel; the
    # production policy is the session default (7-day deleted-file
    # retention, ADR 0006) — never run this against a real table.
    dt.vacuum(0)
    vacuum_s = time.perf_counter() - t0
    after = {"data_files": n_data_files(), "scan_median_s": scan_time()}
    n_rows_after = spark.read.format("delta").load(table).count()
    result = {"micro_batches": len(files), "rows": n_rows,
              "rows_after": n_rows_after, "before": before,
              "files_after_optimize_before_vacuum": after_opt_files,
              "after": after, "optimize_s": optimize_s, "vacuum_s": vacuum_s}
    spark.stop()
    _save("scenario6.json", result)
    return result


# ---------------------------------------------------------------- scenario 7
def bench_s3(local_csv: str, s3_path: str) -> dict:
    import boto3

    from lakehouse.spark_session import MINIO_ENDPOINT
    s3 = boto3.client("s3", endpoint_url=MINIO_ENDPOINT,
                      aws_access_key_id="minioadmin",
                      aws_secret_access_key="minioadmin")
    try:
        s3.create_bucket(Bucket="lakehouse")
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass

    spark = get_spark("p2-s3", driver_memory="1500m", s3a=True)
    df = (_read_csv(spark, local_csv, ORDERS_SCHEMA)
          .withColumn("order_ts", F.to_timestamp("order_ts")))
    local_path = "data/phase2/s3_local_copy"
    df.write.format("delta").mode("overwrite").save(local_path)
    t0 = time.perf_counter()
    df.write.format("delta").mode("overwrite").save(s3_path)
    write_s = time.perf_counter() - t0
    t0 = time.perf_counter()
    back = spark.read.format("delta").load(s3_path)
    agg = back.agg(F.count("*").alias("n"),
                   F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
    read_s = time.perf_counter() - t0
    local = spark.read.format("delta").load(local_path)
    lagg = local.agg(F.count("*").alias("n"),
                     F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
    result = {"s3_path": s3_path, "write_s": write_s, "read_s": read_s,
              "s3_rows": agg["n"], "local_rows": lagg["n"],
              "s3_sum": float(agg["amt"]), "local_sum": float(lagg["amt"]),
              "match": agg["n"] == lagg["n"] and float(agg["amt"]) == float(lagg["amt"])}
    spark.stop()
    _save("scenario7.json", result)
    return result


# ------------------------------------------------------- scenario 2 support
def bench_functional(raw: str, wh: str, cdc_dir: str) -> dict:
    from lakehouse.cdc import (
        apply_customers_cdc_scd2,
        apply_orders_cdc,
        build_customer_scd2_initial,
        read_orders_cdc,
    )
    from lakehouse.reconcile import reconcile

    spark = get_spark("p2-functional", driver_memory="1500m")
    result = {}
    result["reconcile_phase1_warehouse"] = reconcile(spark, raw, wh)

    silver_src = str(Path(wh) / "silver" / "orders")
    target = "data/phase2/cdc_silver"
    (spark.read.format("delta").load(silver_src)
     .write.format("delta").mode("overwrite").save(target))
    before = _checksum(spark, target)
    cdc = read_orders_cdc(spark, str(Path(cdc_dir) / "orders_cdc.csv"))
    t0 = time.perf_counter()
    metrics = apply_orders_cdc(spark, target, cdc)
    result["orders_cdc"] = {"apply_s": time.perf_counter() - t0,
                            "metrics": metrics,
                            "before": before, "after": _checksum(spark, target)}

    scd_path = "data/phase2/customers_scd2"
    n0 = build_customer_scd2_initial(
        spark, str(Path(raw) / "customers" / "customers.csv"), scd_path)
    stats = apply_customers_cdc_scd2(spark, scd_path,
                                     str(Path(cdc_dir) / "customers_cdc.csv"))
    total = spark.read.format("delta").load(scd_path).count()
    result["customers_scd2"] = {"initial_rows": n0, "stats": stats,
                                "total_versions_after": total}
    spark.stop()
    _save("scenario2.json", result)
    return result


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("partitioned")
    p.add_argument("--raw", default="data/phase2/raw1m")
    p.add_argument("--wh", default="data/phase2/wh1m")
    p.add_argument("--runs", type=int, default=2)
    p.add_argument("--no-unpartitioned", action="store_true")
    p = sub.add_parser("skew")
    p.add_argument("--items", default="data/phase2/skew/order_items_skewed.csv")
    p.add_argument("--runs", type=int, default=2)
    p = sub.add_parser("compaction")
    p.add_argument("--micro-dir", default="data/phase2/micro")
    p.add_argument("--table", default="data/phase2/compaction_table")
    p = sub.add_parser("s3")
    p.add_argument("--csv", default="data/phase2/micro/micro_000.csv")
    p.add_argument("--s3-path", default="s3a://lakehouse/warehouse/smoke_orders")
    p = sub.add_parser("functional")
    p.add_argument("--raw", default="data/raw")
    p.add_argument("--wh", default="data/warehouse")
    p.add_argument("--cdc-dir", default="data/phase2/cdc")
    args = ap.parse_args()
    if args.cmd == "partitioned":
        bench_partitioned(args.raw, args.wh, runs=args.runs,
                          unpartitioned=not args.no_unpartitioned)
    elif args.cmd == "skew":
        bench_skew(args.items, runs=args.runs)
    elif args.cmd == "compaction":
        bench_compaction(args.micro_dir, args.table)
    elif args.cmd == "s3":
        bench_s3(args.csv, args.s3_path)
    elif args.cmd == "functional":
        bench_functional(args.raw, args.wh, args.cdc_dir)


if __name__ == "__main__":
    main()
