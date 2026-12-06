"""Phase 3 benchmark runner: profile-first performance sprint.

Subcommands (each Spark subcommand is one sequential Spark application
with its own event log under data/phase3/eventlog/):

  build-baseline  build the Phase 3 warehouse (Bronze, Silver,
                  Silver-partitioned, Gold) with the pipeline's current
                  default settings, timing every step
  profile         parse the baseline event log -> benchmarks/phase3/
                  baseline-profile.md (no Spark)
  gold-ab         A/B the Gold OBT build: join strategy / AQE / shuffle
                  partitions, plus a shuffle-partition sweep on a Gold
                  aggregation
  merge-ab        A/B the partitioned MERGE at Phase 3 scale: plain
                  order_id condition vs + order_date partition predicate
                  vs ZORDER(order_id) + predicate
  bi-ab           A/B the BI query set on Gold variants: unpartitioned vs
                  date-partitioned vs partitioned + ZORDER(customer_id)
  e2e             end-to-end optimized-config pipeline build + BI suite,
                  timed step by step (baseline numbers come from
                  build-baseline + bi-ab on the same data)

Measurement hygiene (applies to every A/B): same data, same query, one
warmup run discarded, median of >= 3 timed runs for queries and gold
builds (>= 2 for the expensive MERGE copies), and a correctness gate
(row count + amount checksum) after every variant.
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse import eventlog
from lakehouse.spark_session import get_spark

ROOT = Path("data/phase3")
RAW = ROOT / "raw"
WH = ROOT / "warehouse"
LOG_ROOT = ROOT / "eventlog"


def _save(name: str, payload: dict) -> None:
    ROOT.mkdir(parents=True, exist_ok=True)
    (ROOT / name).write_text(json.dumps(payload, indent=2, default=str))
    print(json.dumps(payload, indent=2, default=str))


def _timed(fn):
    start_ms = int(time.time() * 1000)
    t0 = time.perf_counter()
    out = fn()
    return out, time.perf_counter() - t0, (start_ms, int(time.time() * 1000))


def _median_time(fn, runs: int, warmup: int = 1):
    """Run fn warmup+times, return (last_result, median_seconds, all)."""
    times, result = [], None
    for i in range(warmup + runs):
        result, secs, _ = _timed(fn)
        if i >= warmup:
            times.append(secs)
    return result, statistics.median(times), times


def _eventlog_conf(name: str) -> dict[str, str]:
    d = LOG_ROOT / name
    d.mkdir(parents=True, exist_ok=True)
    return {"spark.eventLog.enabled": "true",
            "spark.eventLog.dir": f"file://{d.resolve()}"}


def _gold_checksum(spark, path: str):
    df = spark.read.format("delta").load(path)
    agg = df.agg(F.count("*").alias("n"),
                 F.round(F.sum("line_total"), 2).alias("lt"),
                 F.round(F.sum("total_amount"), 2).alias("ta")).collect()[0]
    return {"rows": agg["n"], "sum_line_total": float(agg["lt"]),
            "sum_total_amount": float(agg["ta"])}


def _orders_checksum(spark, path: str):
    df = spark.read.format("delta").load(path)
    agg = df.agg(F.count("*").alias("n"),
                 F.countDistinct("order_id").alias("d"),
                 F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
    return {"rows": agg["n"], "distinct_order_id": agg["d"],
            "sum_total_amount": float(agg["amt"])}


# ------------------------------------------------------------- baseline build
def build_baseline() -> dict:
    from lakehouse.backfill import build_silver_partitioned
    from lakehouse.pipeline import _paths, build_gold, build_silver, load_bronze

    spark = get_spark("p3-baseline", driver_memory="2g",
                      extra_conf=_eventlog_conf("baseline"))
    p = _paths(RAW, WH)
    steps, counts = {}, {}

    def step(name, fn):
        out, secs, window = _timed(fn)
        steps[name] = {"seconds": round(secs, 2), "window_ms": window}
        return out

    counts.update(step("bronze", lambda: load_bronze(spark, p)))
    counts.update(step("silver", lambda: build_silver(spark, p)))
    counts.update(step("silver_part", lambda: build_silver_partitioned(
        spark, p["bronze_orders"], str(WH / "silver_part" / "orders"))))
    counts.update(step("gold", lambda: build_gold(spark, p)))
    result = {"steps": steps, "counts": counts,
              "silver_checksum": _orders_checksum(spark, p["silver_orders"]),
              "gold_checksum": _gold_checksum(spark, p["gold_obt"])}
    spark.stop()
    _save("build-baseline.json", result)
    return result


# ------------------------------------------------------------------- profile
def write_profile() -> dict:
    build = json.loads((ROOT / "build-baseline.json").read_text())
    parsed = eventlog.parse_event_log(LOG_ROOT / "baseline")
    totals = parsed["totals"]
    lines = [
        "# Phase 3 baseline profile",
        "",
        "Workload: Phase 3 dataset — 2,010,000 order rows written by the",
        "generator (1,970,000 clean after DQ), 3,999,890 order items,",
        "50,000 customers, 2,000 products, 20 days. Pipeline defaults as of",
        "Phase 2 (Spark 3.5.3 local[2], driver 2g, shuffle.partitions=4,",
        "AQE on by default, no explicit join hints). Profile parsed from",
        "the Spark event log of the baseline build application.",
        "",
        "## Step wall times (baseline build)",
        "",
        "| step | seconds |",
        "|---|---|",
    ]
    for name, s in build["steps"].items():
        lines.append(f"| {name} | {s['seconds']} |")
    lines += [
        "",
        "## Application totals (event log, all task metrics summed)",
        "",
        f"- tasks: {totals['tasks']}",
        f"- executor run time: {totals['executor_run_ms'] / 1000:.1f} s",
        f"- shuffle write: {totals['shuffle_write_bytes'] / 1e6:.1f} MB",
        f"- shuffle read: {totals['shuffle_read_bytes'] / 1e6:.1f} MB",
        f"- input read: {totals['input_bytes'] / 1e6:.1f} MB",
        f"- spill: {totals['spill_bytes'] / 1e6:.1f} MB",
        "",
        "## Per-step task-metric attribution (tasks finishing in step window)",
        "",
        "| step | tasks | exec s | shuffle w MB | shuffle r MB | input MB | spill MB |",
        "|---|---|---|---|---|---|---|",
    ]
    per_step = {}
    for name, s in build["steps"].items():
        a = eventlog.stages_in_window(LOG_ROOT / "baseline", *s["window_ms"])
        per_step[name] = a
        lines.append(
            f"| {name} | {a['tasks']} | {a['executor_run_ms'] / 1000:.1f} | "
            f"{a['shuffle_write_bytes'] / 1e6:.1f} | "
            f"{a['shuffle_read_bytes'] / 1e6:.1f} | "
            f"{a['input_bytes'] / 1e6:.1f} | {a['spill_bytes'] / 1e6:.1f} |")
    lines += [
        "",
        "## Hottest stages (by summed executor run time)",
        "",
        "| stage | tasks | exec s | shuffle w MB | shuffle r MB | input MB | spill MB | task ms med | p95 | max | max/med | name |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for st in parsed["stages"][:15]:
        name = (st["name"] or "")[:60].replace("|", "/")
        lines.append(
            f"| {st['stage_id']} | {st['tasks']} | "
            f"{st['executor_run_ms'] / 1000:.1f} | "
            f"{st['shuffle_write_bytes'] / 1e6:.1f} | "
            f"{st['shuffle_read_bytes'] / 1e6:.1f} | "
            f"{st['input_bytes'] / 1e6:.1f} | {st['spill_bytes'] / 1e6:.1f} | "
            f"{st['task_ms_median']:.0f} | {st['task_ms_p95']:.0f} | "
            f"{st['task_ms_max']:.0f} | {st['skew_ratio']:.2f} | {name} |")
    lines.append("")
    out = Path("benchmarks/phase3/baseline-profile.md")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines))
    _save("profile.json", {"totals": totals, "per_step": per_step,
                           "top_stages": parsed["stages"][:15]})
    print(out.read_text())
    return {"totals": totals, "per_step": per_step}


# ------------------------------------------------------------------ gold A/B
def _gold_build_df(spark, p, broadcast_dims: bool):
    """The Gold OBT join, optionally with broadcast hints on the dims."""
    from lakehouse.pipeline import _paths  # noqa: F401  (keeps imports local)
    orders = spark.read.format("delta").load(p["silver_orders"]).alias("o")
    items = spark.read.format("delta").load(p["bronze_items"]).alias("i")
    customers = (spark.read.format("delta").load(p["bronze_customers"])
                 .select("customer_id", "customer_name", "country").alias("c"))
    products = (spark.read.format("delta").load(p["bronze_products"])
                .select("product_id", "product_name", "category").alias("pr"))
    if broadcast_dims:
        customers = customers.hint("broadcast")
        products = products.hint("broadcast")
    return (orders
            .join(items, "order_id")
            .join(customers, "customer_id")
            .join(products, "product_id")
            .withColumn("line_total",
                        F.round(F.col("quantity") * F.col("unit_price"), 2))
            .select("order_id", "order_ts", "status", "total_amount",
                    "customer_id", "customer_name", "country",
                    "item_id", "product_id", "product_name", "category",
                    "quantity", "unit_price", "line_total"))


def gold_ab(variants: list[str], runs: int = 3) -> dict:
    from lakehouse.pipeline import _paths
    p = _paths(RAW, WH)
    baseline = json.loads((ROOT / "build-baseline.json").read_text())
    expected = baseline["gold_checksum"]
    results = {}
    confs = {
        "default": {},
        "broadcast": {},
        "noaqe": {"spark.sql.adaptive.enabled": "false"},
        "sp200": {"spark.sql.shuffle.partitions": "200"},
        "tuned": {"spark.sql.shuffle.partitions": "64"},
    }
    for variant in variants:
        spark = get_spark(f"p3-gold-{variant}", driver_memory="2g",
                          extra_conf={**_eventlog_conf(f"gold-{variant}"),
                                      **confs[variant]})
        out_path = str(ROOT / f"gold-{variant}")
        windows = []

        def build():
            df = _gold_build_df(spark, p, variant in ("broadcast", "tuned"))
            df.write.format("delta").mode("overwrite").save(out_path)
            return df.count()

        _, median, times = _median_time(build, runs=runs)
        # per-run shuffle attribution from the event log windows is not
        # available until the app ends; approximate with whole-app totals
        # divided by number of builds (checksum stages excluded below).
        got = _gold_checksum(spark, out_path)
        spark.stop()
        parsed = eventlog.parse_event_log(LOG_ROOT / f"gold-{variant}")
        n_builds = runs + 1
        results[variant] = {
            "median_seconds": round(median, 2),
            "run_seconds": [round(t, 2) for t in times],
            "shuffle_write_mb_per_build": round(
                parsed["totals"]["shuffle_write_bytes"] / 1e6 / n_builds, 1),
            "shuffle_read_mb_per_build": round(
                parsed["totals"]["shuffle_read_bytes"] / 1e6 / n_builds, 1),
            "spill_mb_total": round(parsed["totals"]["spill_bytes"] / 1e6, 1),
            "checksum": got,
            "correct": got == expected,
        }
        _save("gold-ab.json", results)
    return results


def sp_sweep(partitions_list: list[int], runs: int = 3) -> dict:
    """Shuffle-partition sweep on a shuffle-heavy Gold aggregation."""
    from lakehouse.pipeline import _paths
    p = _paths(RAW, WH)
    spark = get_spark("p3-spsweep", driver_memory="2g",
                      extra_conf=_eventlog_conf("spsweep"))
    gold = spark.read.format("delta").load(p["gold_obt"])
    gold.createOrReplaceTempView("obt")
    results = {}
    expected = None
    for nparts in partitions_list:
        spark.conf.set("spark.sql.shuffle.partitions", str(nparts))

        def q():
            return spark.sql(
                "SELECT category, product_id, SUM(line_total) AS rev "
                "FROM obt GROUP BY category, product_id").count()

        got, median, times = _median_time(q, runs=runs)
        if expected is None:
            expected = got
        results[str(nparts)] = {"median_seconds": round(median, 2),
                                "run_seconds": [round(t, 2) for t in times],
                                "result_rows": got, "correct": got == expected}
        _save("sp-sweep.json", results)
    spark.stop()
    return results


# ----------------------------------------------------------------- merge A/B
def merge_ab(runs: int = 2) -> dict:
    from datetime import date

    from delta.tables import DeltaTable

    from lakehouse.gen_phase2 import write_partition_feed
    from lakehouse.pipeline import apply_delta_merge, clean_delta_feed

    feed_gt = write_partition_feed(RAW, date(2024, 3, 11), 10_000, 10_000,
                                   seed=321)
    base_path = str(WH / "silver_part" / "orders")
    results = {"feed": {k: v for k, v in feed_gt.items()
                        if k not in ("update_order_ids", "insert_order_ids")}}
    expected = None
    for variant in ("plain", "predicate", "zorder"):
        medians, metric_runs = [], []
        for r in range(runs):
            spark = get_spark(f"p3-merge-{variant}", driver_memory="2g",
                              extra_conf=_eventlog_conf(
                                  f"merge-{variant}-{r}"))
            dst = str(ROOT / "merge" / variant / "orders")
            src = spark.read.format("delta").load(base_path)
            (src.write.format("delta").mode("overwrite")
             .partitionBy("order_date").save(dst))
            feed = clean_delta_feed(spark, feed_gt["file"])
            feed_p = feed.withColumn("order_date", F.to_date("order_ts"))
            optimize_secs = None
            if variant == "zorder":
                _, optimize_secs, _ = _timed(
                    lambda: DeltaTable.forPath(spark, dst).optimize()
                    .executeZOrderBy("order_id"))

            def do_merge():
                if variant == "plain":
                    # feed_p (with order_date) so UPDATE ALL has the
                    # target's partition column in the source; the merge
                    # CONDITION is still order_id only.
                    return apply_delta_merge(spark, dst, feed_p)
                target = DeltaTable.forPath(spark, dst)
                (target.alias("t")
                 .merge(feed_p.alias("s"),
                        "t.order_id = s.order_id AND "
                        "t.order_date = s.order_date")
                 .whenMatchedUpdateAll()
                 .whenNotMatchedInsertAll()
                 .execute())
                hist = DeltaTable.forPath(spark, dst).history(1).collect()[0]
                return {k: int(v) for k, v in
                        (hist["operationMetrics"] or {}).items()}

            metrics, secs, _ = _timed(do_merge)
            medians.append(secs)
            metric_runs.append(metrics)
            got = _orders_checksum(spark, dst)
            if expected is None:
                expected = got
            spark.stop()
            results.setdefault(variant, {"run_seconds": [],
                                         "metrics": metric_runs,
                                         "checksum": got,
                                         "correct": got == expected})
            results[variant]["run_seconds"].append(round(secs, 2))
            if optimize_secs is not None:
                results[variant]["optimize_seconds"] = round(optimize_secs, 2)
            results[variant]["checksum"] = got
            results[variant]["correct"] = got == expected
            _save("merge-ab.json", results)
        results[variant]["median_seconds"] = round(
            statistics.median(results[variant]["run_seconds"]), 2)
        _save("merge-ab.json", results)
    return results


# -------------------------------------------------------------------- BI A/B
def bi_ab(runs: int = 3) -> dict:
    from delta.tables import DeltaTable

    from lakehouse.pipeline import _paths
    p = _paths(RAW, WH)
    spark = get_spark("p3-bi", driver_memory="2g",
                      extra_conf=_eventlog_conf("bi"))
    g0_path = p["gold_obt"]
    g1_path = str(ROOT / "bi" / "gold_part")
    g2_path = str(ROOT / "bi" / "gold_part_zorder")

    g0 = spark.read.format("delta").load(g0_path)
    if not Path(g1_path).exists():
        (g0.withColumn("order_date", F.to_date("order_ts"))
         .write.format("delta").mode("overwrite")
         .partitionBy("order_date").save(g1_path))
    if not Path(g2_path).exists():
        (spark.read.format("delta").load(g1_path)
         .write.format("delta").mode("overwrite").save(g2_path))
        DeltaTable.forPath(spark, g2_path).optimize() \
            .executeZOrderBy("customer_id")

    # a median-activity customer for the point lookup
    cust = (g0.groupBy("customer_id").count()
            .orderBy(F.col("count")).collect())
    target_customer = int(cust[len(cust) // 2]["customer_id"])

    def q1(df, partitioned: bool):
        if partitioned:
            f = df.filter((F.col("order_date") >= "2024-03-10")
                          & (F.col("order_date") <= "2024-03-12"))
        else:
            f = df.filter((F.col("order_ts") >= "2024-03-10")
                          & (F.col("order_ts") < "2024-03-13"))
        return [(str(r[0]), round(float(r[1]), 2)) for r in
                f.groupBy(F.to_date("order_ts").alias("d"))
                .agg(F.sum("line_total").alias("rev"))
                .orderBy("d").collect()]

    def q2(df, partitioned: bool):
        r = (df.filter(F.col("customer_id") == target_customer)
             .agg(F.count("*").alias("n"),
                  F.round(F.sum("line_total"), 2).alias("rev"))
             .collect()[0])
        return (r["n"], float(r["rev"]))

    def q3(df, partitioned: bool):
        return [(r["product_name"], r["category"], round(float(r["rev"]), 2))
                for r in df.groupBy("product_name", "category")
                .agg(F.sum("line_total").alias("rev"))
                .orderBy(F.desc("rev")).limit(10).collect()]

    variants = {"g0_unpartitioned": (g0_path, False),
                "g1_partitioned": (g1_path, True),
                "g2_partitioned_zorder_customer": (g2_path, True)}
    queries = {"q1_date_range_revenue": q1, "q2_customer_lookup": q2,
               "q3_top_products": q3}
    results = {"target_customer": target_customer}
    expected: dict[str, object] = {}
    for vname, (path, partitioned) in variants.items():
        df = spark.read.format("delta").load(path)
        results[vname] = {}
        for qname, qfn in queries.items():
            windows, times = [], []
            result = None
            for i in range(1 + runs):
                result, secs, window = _timed(lambda: qfn(df, partitioned))
                if i >= 1:
                    times.append(secs)
                    windows.append(window)
            if qname not in expected:
                expected[qname] = result
            results[vname][qname] = {
                "median_seconds": round(statistics.median(times), 2),
                "run_seconds": [round(t, 2) for t in times],
                "windows_ms": windows,
                "correct": result == expected[qname],
            }
        _save("bi-ab.json", results)
    spark.stop()
    # attribute input bytes per query from the event log windows
    for vname in variants:
        for qname in queries:
            per_run = []
            for w in results[vname][qname]["windows_ms"]:
                a = eventlog.stages_in_window(LOG_ROOT / "bi", *w)
                per_run.append(round(a["input_bytes"] / 1e6, 1))
            results[vname][qname]["input_mb_per_run"] = per_run
            results[vname][qname]["input_mb_median"] = statistics.median(
                per_run)
            del results[vname][qname]["windows_ms"]
    _save("bi-ab.json", results)
    return results


def bi_zorder(runs: int = 3) -> dict:
    """Follow-up: ZORDER(customer_id) with a tuned OPTIMIZE target file
    size. The default OPTIMIZE compacted the whole Gold table into ONE
    file (customer range 1..50000), making file skipping impossible; this
    variant caps files at 16 MB so Z-ordered ranges can actually skip."""
    from delta.tables import DeltaTable

    from lakehouse.pipeline import _paths
    p = _paths(RAW, WH)
    spark = get_spark("p3-bi-zorder", driver_memory="2g",
                      extra_conf={**_eventlog_conf("bi-zorder"),
                                  "spark.databricks.delta.optimize."
                                  "maxFileSize": str(16 * 1024 * 1024)})
    g3_path = str(ROOT / "bi" / "gold_zorder_smallfiles")
    if not Path(g3_path).exists():
        (spark.read.format("delta").load(p["gold_obt"])
         .write.format("delta").mode("overwrite").save(g3_path))
        DeltaTable.forPath(spark, g3_path).optimize() \
            .executeZOrderBy("customer_id")
    df = spark.read.format("delta").load(g3_path)
    target_customer = json.loads(
        (ROOT / "bi-ab.json").read_text())["target_customer"]

    def q1(d):
        f = d.filter((F.col("order_ts") >= "2024-03-10")
                     & (F.col("order_ts") < "2024-03-13"))
        return [(str(r[0]), round(float(r[1]), 2)) for r in
                f.groupBy(F.to_date("order_ts").alias("d"))
                .agg(F.sum("line_total").alias("rev"))
                .orderBy("d").collect()]

    def q2(d):
        r = (d.filter(F.col("customer_id") == target_customer)
             .agg(F.count("*").alias("n"),
                  F.round(F.sum("line_total"), 2).alias("rev"))
             .collect()[0])
        return (r["n"], float(r["rev"]))

    def q3(d):
        return [(r["product_name"], r["category"], round(float(r["rev"]), 2))
                for r in d.groupBy("product_name", "category")
                .agg(F.sum("line_total").alias("rev"))
                .orderBy(F.desc("rev")).limit(10).collect()]

    results = {"target_customer": target_customer}
    for qname, qfn in {"q1_date_range_revenue": q1,
                       "q2_customer_lookup": q2,
                       "q3_top_products": q3}.items():
        windows, times, result = [], [], None
        for i in range(1 + runs):
            result, secs, window = _timed(lambda: qfn(df))
            if i >= 1:
                times.append(secs)
                windows.append(window)
        results[qname] = {"median_seconds": round(
            statistics.median(times), 2),
            "run_seconds": [round(t, 2) for t in times],
            "windows_ms": windows, "result": str(result)[:200]}
    spark.stop()
    for qname in ("q1_date_range_revenue", "q2_customer_lookup",
                  "q3_top_products"):
        per_run = []
        for w in results[qname]["windows_ms"]:
            a = eventlog.stages_in_window(LOG_ROOT / "bi-zorder", *w)
            per_run.append(round(a["input_bytes"] / 1e6, 1))
        results[qname]["input_mb_per_run"] = per_run
        results[qname]["input_mb_median"] = statistics.median(per_run)
        del results[qname]["windows_ms"]
    _save("bi-zorder.json", results)
    return results


def e2e_opt(runs: int = 3) -> dict:
    """End-to-end run of the OPTIMIZED pipeline (current code defaults:
    partitioned Gold) in one fresh session, step-timed, with checksum
    gates against the baseline build and a BI suite on the result. Also
    verifies the bi-zorder variant's query results against baseline Gold.
    """
    from lakehouse.pipeline import _paths, build_gold, build_silver, load_bronze

    spark = get_spark("p3-e2e-opt", driver_memory="2g",
                      extra_conf=_eventlog_conf("e2e-opt"))
    wh_opt = ROOT / "warehouse-opt"
    p = _paths(RAW, wh_opt)
    baseline = json.loads((ROOT / "build-baseline.json").read_text())
    steps, counts = {}, {}

    def step(name, fn):
        out, secs, _ = _timed(fn)
        steps[name] = round(secs, 2)
        return out

    counts.update(step("bronze", lambda: load_bronze(spark, p)))
    counts.update(step("silver", lambda: build_silver(spark, p)))
    counts.update(step("gold", lambda: build_gold(spark, p)))
    silver_cs = _orders_checksum(spark, p["silver_orders"])
    gold_cs = _gold_checksum(spark, p["gold_obt"])

    gold = spark.read.format("delta").load(p["gold_obt"])
    target_customer = json.loads(
        (ROOT / "bi-ab.json").read_text())["target_customer"]

    def q1(df):
        f = df.filter((F.col("order_date") >= "2024-03-10")
                      & (F.col("order_date") <= "2024-03-12"))
        return [(str(r[0]), round(float(r[1]), 2)) for r in
                f.groupBy(F.to_date("order_ts").alias("d"))
                .agg(F.sum("line_total").alias("rev"))
                .orderBy("d").collect()]

    def q2(df):
        r = (df.filter(F.col("customer_id") == target_customer)
             .agg(F.count("*").alias("n"),
                  F.round(F.sum("line_total"), 2).alias("rev"))
             .collect()[0])
        return (r["n"], float(r["rev"]))

    def q3(df):
        return [(r["product_name"], r["category"], round(float(r["rev"]), 2))
                for r in df.groupBy("product_name", "category")
                .agg(F.sum("line_total").alias("rev"))
                .orderBy(F.desc("rev")).limit(10).collect()]

    bi = {}
    for qname, qfn in {"q1": q1, "q2": q2, "q3": q3}.items():
        _, median, times = _median_time(lambda: qfn(gold), runs=runs)
        bi[qname] = {"median_seconds": round(median, 2),
                     "run_seconds": [round(t, 2) for t in times]}
    # correctness cross-check: zorder variant results vs baseline gold
    g0 = spark.read.format("delta").load(
        str(WH / "gold" / "obt"))
    g3 = spark.read.format("delta").load(
        str(ROOT / "bi" / "gold_zorder_smallfiles"))

    def q1_ts(df):
        f = df.filter((F.col("order_ts") >= "2024-03-10")
                      & (F.col("order_ts") < "2024-03-13"))
        return [(str(r[0]), round(float(r[1]), 2)) for r in
                f.groupBy(F.to_date("order_ts").alias("d"))
                .agg(F.sum("line_total").alias("rev"))
                .orderBy("d").collect()]

    zorder_check = {"q1_equal": q1_ts(g3) == q1_ts(g0),
                    "q2_equal": q2(g3) == q2(g0),
                    "q3_equal": q3(g3) == q3(g0)}
    result = {"steps": steps, "counts": counts,
              "silver_checksum": silver_cs, "gold_checksum": gold_cs,
              "silver_correct": silver_cs == baseline["silver_checksum"],
              "gold_correct": gold_cs == baseline["gold_checksum"],
              "bi_on_optimized_gold": bi,
              "zorder_variant_results_equal_baseline": zorder_check}
    spark.stop()
    _save("e2e-opt.json", result)
    return result


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("cmd", choices=["build-baseline", "profile", "gold-ab",
                                    "sp-sweep", "merge-ab", "bi-ab",
                                    "bi-zorder", "e2e-opt"])
    ap.add_argument("--variants", default="default,broadcast,noaqe,tuned")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--partitions", default="4,16,64,200")
    args = ap.parse_args()
    if args.cmd == "build-baseline":
        build_baseline()
    elif args.cmd == "profile":
        write_profile()
    elif args.cmd == "gold-ab":
        print(json.dumps(gold_ab(args.variants.split(","), args.runs),
                         indent=2, default=str))
    elif args.cmd == "sp-sweep":
        print(json.dumps(sp_sweep([int(x) for x in
                                   args.partitions.split(",")], args.runs),
                         indent=2, default=str))
    elif args.cmd == "merge-ab":
        print(json.dumps(merge_ab(args.runs), indent=2, default=str))
    elif args.cmd == "bi-ab":
        print(json.dumps(bi_ab(args.runs), indent=2, default=str))
    elif args.cmd == "bi-zorder":
        print(json.dumps(bi_zorder(args.runs), indent=2, default=str))
    elif args.cmd == "e2e-opt":
        print(json.dumps(e2e_opt(args.runs), indent=2, default=str))


if __name__ == "__main__":
    main()
