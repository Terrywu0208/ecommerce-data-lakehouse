"""Cross-layer reconciliation (Phase 2, scenario 2; deepened in Phase 4).

Compares row counts and `sum(total_amount)` along the orders chain

    source CSVs  ->  Bronze  ->  Silver + Quarantine  ->  Gold + Orphans

and raises `ReconciliationError` listing every mismatch.

Phase-4 deepening (review fix): the original version compared only
whole-table totals, which can net off (+100 orders on day 1, -100 on
day 2 passes), never checked freshness, and treated Gold as the only
Silver sink. The checks now also run **per order_date**, compare
`max(order_ts)` freshness across layers, and account for the Gold
orphans table (orders whose dimension rows had not landed — see
`pipeline._obt_rows`), so

    Silver orders with items  ==  Gold orders  +  orphan orders

must hold in total, per day, and at the freshness edge. The Gold
line-level check de-duplicates nothing away: it recomputes expected
line totals from Bronze items joined to Silver, so a join fan-out in
`build_gold` (which a distinct-orders check masks by construction)
shows up as a mismatch.
"""

from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from lakehouse.pipeline import ORDERS_SCHEMA, _paths

TOL = 0.01  # sums are rounded to cents; allow float dust only

_ORPHAN_SCHEMA = StructType([
    StructField("order_id", LongType()),
    StructField("item_id", LongType()),
    StructField("customer_id", LongType()),
    StructField("product_id", LongType()),
    StructField("orphan_reason", StringType()),
])


class ReconciliationError(AssertionError):
    """Raised when any layer-to-layer check fails."""


def _count_sum(df) -> tuple[int, float]:
    agg = df.agg(F.count("*").alias("n"),
                 F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
    return agg["n"], float(agg["amt"] or 0.0)


def _distinct_orders(df):
    return df.select("order_id", "total_amount").dropDuplicates(["order_id"])


def reconcile(spark: SparkSession, raw_dir: str | Path,
              warehouse_dir: str | Path) -> dict:
    """Run all checks; return the report dict or raise ReconciliationError."""
    p = _paths(raw_dir, warehouse_dir)
    src = spark.read.option("header", True).schema(ORDERS_SCHEMA) \
        .csv(p["raw_orders"])
    bronze = spark.read.format("delta").load(p["bronze_orders"])
    silver = spark.read.format("delta").load(p["silver_orders"])
    quarantine = spark.read.format("delta").load(p["quarantine"])
    obt = spark.read.format("delta").load(p["gold_obt"])
    if DeltaTable.isDeltaTable(spark, p["gold_orphans"]):
        orphans = spark.read.format("delta").load(p["gold_orphans"])
    else:  # warehouses built before the orphans table existed
        orphans = spark.createDataFrame([], _ORPHAN_SCHEMA)

    layers = {
        "source": _count_sum(src),
        "bronze": _count_sum(bronze),
        "silver": _count_sum(silver),
        "quarantine": _count_sum(quarantine),
        "gold_distinct_orders": _count_sum(_distinct_orders(obt)),
        "orphan_distinct_orders": _count_sum(
            _distinct_orders(orphans.join(
                silver.select("order_id", "total_amount"), "order_id"))),
    }
    # Silver orders that carry at least one item: the population Gold +
    # orphans must account for (item-less orders are a grain exclusion).
    items = spark.read.format("delta").load(p["bronze_items"])
    silver_with_items = silver.join(
        items.select("order_id").distinct(), "order_id", "left_semi")
    layers["silver_with_items"] = _count_sum(silver_with_items)

    # Gold line-level check: expected lines are Bronze items on Silver
    # orders whose dimensions resolve (orphan lines excluded on both
    # sides); a fan-out in build_gold changes this count/sum.
    customers = spark.read.format("delta").load(p["bronze_customers"])
    products = spark.read.format("delta").load(p["bronze_products"])
    expected_lines = (
        items.join(silver.select("order_id", "customer_id"), "order_id")
        .join(customers.select("customer_id").dropDuplicates(),
              "customer_id", "left_semi")
        .join(products.select("product_id").dropDuplicates(),
              "product_id", "left_semi")
        .withColumn("lt", F.round(F.col("quantity") * F.col("unit_price"), 2)))
    exp = expected_lines.agg(F.count("*").alias("n"),
                             F.round(F.sum("lt"), 2).alias("amt")).collect()[0]
    got = obt.agg(F.count("*").alias("n"),
                  F.round(F.sum("line_total"), 2).alias("amt")).collect()[0]
    layers["gold_lines"] = (got["n"], float(got["amt"] or 0.0))
    layers["expected_lines"] = (exp["n"], float(exp["amt"] or 0.0))

    # Per-day check: totals net off across days; per-day counts cannot.
    def _per_day(df):
        return {r["d"]: r["n"] for r in (
            df.withColumn("d", F.to_date("order_ts"))
            .groupBy("d").agg(F.count("*").alias("n")).collect())}

    def _distinct_with_ts(df):
        return (df.select("order_id", "order_ts", "total_amount")
                .dropDuplicates(["order_id"]))

    silver_day = _per_day(_distinct_with_ts(silver_with_items))
    gold_day = _per_day(_distinct_with_ts(obt))
    orphan_day = _per_day(
        orphans.join(silver.select("order_id", "order_ts"), "order_id")
        .select("order_id", "order_ts").dropDuplicates(["order_id"]))
    per_day_ok = all(
        silver_day.get(d, 0) == gold_day.get(d, 0) + orphan_day.get(d, 0)
        for d in set(silver_day) | set(gold_day) | set(orphan_day))

    # Freshness: the newest Silver order (with items) must be visible in
    # Gold or orphans — a silently stuck Gold build fails here even if
    # historical counts happen to match.
    def _max_ts(df):
        return df.agg(F.max("order_ts").alias("m")).collect()[0]["m"]

    gold_max = _max_ts(obt) if layers["gold_distinct_orders"][0] else None
    orphan_max = (_max_ts(orphans.join(
        silver.select("order_id", "order_ts"), "order_id"))
        if layers["orphan_distinct_orders"][0] else None)
    visible_max = max([t for t in (gold_max, orphan_max) if t is not None],
                      default=None)
    freshness_ok = visible_max == _max_ts(silver_with_items)

    checks = {
        "source==bronze": (
            layers["source"][0] == layers["bronze"][0]
            and abs(layers["source"][1] - layers["bronze"][1]) <= TOL),
        "gold_lines==silver_items_lines": (
            layers["gold_lines"][0] == layers["expected_lines"][0]
            and abs(layers["gold_lines"][1]
                    - layers["expected_lines"][1]) <= TOL),
        "bronze==silver+quarantine": (
            layers["bronze"][0]
            == layers["silver"][0] + layers["quarantine"][0]
            and abs(layers["bronze"][1]
                    - (layers["silver"][1] + layers["quarantine"][1])) <= TOL),
        "silver_with_items==gold+orphans": (
            layers["silver_with_items"][0]
            == layers["gold_distinct_orders"][0]
            + layers["orphan_distinct_orders"][0]
            and abs(layers["silver_with_items"][1]
                    - (layers["gold_distinct_orders"][1]
                       + layers["orphan_distinct_orders"][1])) <= TOL),
        "per_day_silver==gold+orphans": per_day_ok,
        "freshness_max_order_ts": freshness_ok,
    }
    report = {"layers": {k: {"rows": n, "sum_total_amount": amt}
                         for k, (n, amt) in layers.items()},
              "checks": checks, "ok": all(checks.values())}
    if not report["ok"]:
        failed = [name for name, ok in checks.items() if not ok]
        raise ReconciliationError(
            f"reconciliation failed: {failed}; layers={report['layers']}")
    return report
