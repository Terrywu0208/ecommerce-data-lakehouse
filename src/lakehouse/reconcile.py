"""Cross-layer reconciliation (Phase 2, scenario 2).

Compares row counts and `sum(total_amount)` along the orders chain

    source CSVs  ->  Bronze  ->  Silver + Quarantine  ->  Gold (distinct orders)

and raises `ReconciliationError` listing every mismatch. The Gold check
de-duplicates the One Big Table back to one row per order before summing,
because the OBT repeats `total_amount` on every order line.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.pipeline import ORDERS_SCHEMA, _paths

TOL = 0.01  # sums are rounded to cents; allow float dust only


class ReconciliationError(AssertionError):
    """Raised when any layer-to-layer check fails."""


def _count_sum(df) -> tuple[int, float]:
    agg = df.agg(F.count("*").alias("n"),
                 F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
    return agg["n"], float(agg["amt"] or 0.0)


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

    layers = {
        "source": _count_sum(src),
        "bronze": _count_sum(bronze),
        "silver": _count_sum(silver),
        "quarantine": _count_sum(quarantine),
        "gold_distinct_orders": _count_sum(
            obt.select("order_id", "total_amount").dropDuplicates(["order_id"])),
    }
    checks = {
        "source==bronze": layers["source"] == layers["bronze"],
        "bronze==silver+quarantine": (
            layers["bronze"][0]
            == layers["silver"][0] + layers["quarantine"][0]
            and abs(layers["bronze"][1]
                    - (layers["silver"][1] + layers["quarantine"][1])) <= TOL),
        "silver==gold_distinct_orders": (
            layers["silver"][0] == layers["gold_distinct_orders"][0]
            and abs(layers["silver"][1]
                    - layers["gold_distinct_orders"][1]) <= TOL),
    }
    report = {"layers": {k: {"rows": n, "sum_total_amount": amt}
                         for k, (n, amt) in layers.items()},
              "checks": checks, "ok": all(checks.values())}
    if not report["ok"]:
        failed = [name for name, ok in checks.items() if not ok]
        raise ReconciliationError(
            f"reconciliation failed: {failed}; layers={report['layers']}")
    return report
