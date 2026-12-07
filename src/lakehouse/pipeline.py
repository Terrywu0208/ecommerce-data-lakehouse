"""Medallion pipeline: Bronze -> Silver (+ quarantine) -> Gold (One Big Table).

Bronze ingests the raw CSV landing files as-is (plus ingest metadata).
Silver applies declarative type casts and the data-quality rules from
`dq.py`; failed rows go to the quarantine Delta table. Gold denormalizes
Silver orders with order items, customers and products into a One Big Table
for BI. Incremental order feeds are applied to Silver with a Delta MERGE
upsert keyed on `order_id` (`apply_delta_merge`).
"""

from __future__ import annotations

import argparse
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from lakehouse import dq
from lakehouse.spark_session import get_spark

ORDERS_SCHEMA = StructType([
    StructField("order_id", LongType()),
    StructField("customer_id", LongType()),
    StructField("order_ts", StringType()),
    StructField("status", StringType()),
    StructField("total_amount", DoubleType()),
    StructField("source_row_no", LongType()),
])

ITEMS_SCHEMA = StructType([
    StructField("item_id", LongType()),
    StructField("order_id", LongType()),
    StructField("product_id", LongType()),
    StructField("quantity", LongType()),
    StructField("unit_price", DoubleType()),
])


def _paths(raw_dir: str | Path, warehouse_dir: str | Path) -> dict[str, str]:
    raw, wh = Path(raw_dir), Path(warehouse_dir)
    return {
        "raw_orders": str(raw / "orders"),
        "raw_items": str(raw / "order_items"),
        "raw_customers": str(raw / "customers"),
        "raw_products": str(raw / "products"),
        "bronze_orders": str(wh / "bronze" / "orders"),
        "bronze_items": str(wh / "bronze" / "order_items"),
        "bronze_customers": str(wh / "bronze" / "customers"),
        "bronze_products": str(wh / "bronze" / "products"),
        "silver_orders": str(wh / "silver" / "orders"),
        "quarantine": str(wh / "silver" / "quarantine"),
        "gold_obt": str(wh / "gold" / "obt"),
    }


def _read_csv(spark: SparkSession, path: str, schema: StructType | None = None):
    reader = spark.read.option("header", True)
    if schema is not None:
        reader = reader.schema(schema)
    else:
        reader = reader.option("inferSchema", True)
    return reader.csv(path)


def load_bronze(spark: SparkSession, p: dict[str, str]) -> dict[str, int]:
    """Ingest raw landing files into Bronze Delta tables, as-is."""
    counts = {}
    jobs = [
        ("bronze_orders", _read_csv(spark, p["raw_orders"], ORDERS_SCHEMA)),
        ("bronze_items", _read_csv(spark, p["raw_items"], ITEMS_SCHEMA)),
        ("bronze_customers", _read_csv(spark, p["raw_customers"])),
        ("bronze_products", _read_csv(spark, p["raw_products"])),
    ]
    for name, df in jobs:
        df = (df.withColumn("_source_file", F.input_file_name())
              .withColumn("_ingested_at", F.current_timestamp()))
        df.write.format("delta").mode("overwrite").save(p[name])
        counts[name] = df.count()
    return counts


def build_silver(spark: SparkSession, p: dict[str, str]) -> dict[str, int]:
    """Clean Bronze orders into Silver; route rule failures to quarantine."""
    bronze = spark.read.format("delta").load(p["bronze_orders"])
    typed = (bronze
             .withColumn("order_ts", F.to_timestamp("order_ts"))
             .drop("_source_file", "_ingested_at"))
    silver, quarantine = dq.apply_rules(typed)
    silver.write.format("delta").mode("overwrite").save(p["silver_orders"])
    quarantine.write.format("delta").mode("overwrite").save(p["quarantine"])
    return {"silver_orders": silver.count(), "quarantine": quarantine.count()}


def build_gold(spark: SparkSession, p: dict[str, str]) -> dict[str, int]:
    """Denormalize Silver orders + items + customers + products into the OBT."""
    orders = spark.read.format("delta").load(p["silver_orders"]).alias("o")
    items = spark.read.format("delta").load(p["bronze_items"]).alias("i")
    # Dimension tables are read with inferred schema and carry no DQ pass,
    # so de-duplicate on the join key before joining: a duplicated
    # dimension row would otherwise fan the OBT out and inflate
    # line_total. The OBT grain is one row per order *item*; orders with
    # no items do not appear (that is what an item-level OBT means).
    customers = (spark.read.format("delta").load(p["bronze_customers"])
                 .select("customer_id", "customer_name", "country")
                 .dropDuplicates(["customer_id"]).alias("c"))
    products = (spark.read.format("delta").load(p["bronze_products"])
                .select("product_id", "product_name", "category")
                .dropDuplicates(["product_id"]).alias("pr"))
    obt = (orders
           .join(items, "order_id")
           .join(customers, "customer_id")
           .join(products, "product_id")
           .withColumn("line_total",
                       F.round(F.col("quantity") * F.col("unit_price"), 2))
           .withColumn("order_date", F.to_date("order_ts"))
           .select("order_id", "order_ts", "order_date", "status",
                   "total_amount",
                   "customer_id", "customer_name", "country",
                   "item_id", "product_id", "product_name", "category",
                   "quantity", "unit_price", "line_total"))
    # Phase 3 (measured): partitioning Gold by order_date cuts the bytes
    # scanned by the date-range BI query 38.9 MB -> 5.8 MB (6.7x) via
    # partition pruning; see benchmarks/results-phase3.md.
    (obt.write.format("delta").mode("overwrite")
     .partitionBy("order_date").save(p["gold_obt"]))
    return {"gold_obt": obt.count()}


def run_pipeline(spark: SparkSession, raw_dir: str | Path,
                 warehouse_dir: str | Path) -> dict[str, int]:
    p = _paths(raw_dir, warehouse_dir)
    counts = {}
    counts.update(load_bronze(spark, p))
    counts.update(build_silver(spark, p))
    counts.update(build_gold(spark, p))
    return counts


def clean_delta_feed(spark: SparkSession, delta_csv_glob: str) -> DataFrame:
    """Read a raw orders delta CSV and apply the same typing + DQ rules.

    Fail-fast contract (deliberate): benchmark/test feeds are generated
    clean, so any DQ failure here is a generator bug and raises. The
    production-shaped ingest path is `backfill.ingest_orders_day`, which
    instead quarantines bad rows and proceeds.
    """
    raw = _read_csv(spark, delta_csv_glob, ORDERS_SCHEMA)
    typed = raw.withColumn("order_ts", F.to_timestamp("order_ts"))
    valid, bad = dq.apply_rules(typed)
    n_bad = bad.count()
    if n_bad:
        raise ValueError(f"delta feed contains {n_bad} rows failing DQ rules")
    return valid


def apply_delta_merge(spark: SparkSession, target_path: str,
                      delta_df: DataFrame,
                      partition_col: str | None = None) -> dict[str, int]:
    """Upsert `delta_df` into the Delta table at `target_path` on order_id.

    When `partition_col` is given (and present on both sides), it is added
    to the merge condition so Delta can prune the target scan to the
    partitions the feed touches. Effect on scan time and wall time is
    measured in benchmarks/results-phase3.md (see the MERGE A/B table;
    per-run values are reported there, not a single best run).

    Partition-moving corrections: if a feed row's `order_id` already
    exists in the target under a *different* partition value, a
    predicate-only merge condition would never match it and would insert
    a duplicate. Such rows are therefore deleted from the target first
    and re-inserted by the merge (delete+insert, the standard handling
    for partition-key changes); the returned metrics include
    `rows_deleted_partition_move`. Regression-tested in
    tests/test_phase3_perf.py.

    Preconditions and limits (round-2 review):
    - The feed is de-duplicated on `order_id` first (latest
      `source_row_no` wins when present): a feed carrying both the old-
      and new-partition row for one order would otherwise insert both
      after the pre-delete.
    - The delete and the MERGE are two separate Delta commits, not one
      atomic operation: a crash between them leaves the moved orders
      deleted until the same feed is re-run (the re-run restores them,
      because the merge then inserts them as unmatched). Likewise the
      moved-id list is collected to the driver, which bounds this path
      to feeds whose moved set fits in driver memory.
    - `delta_df` must be an independent dataset (a file/feed), not a
      live view of the target table — the pre-delete would change what a
      self-referential view returns when the merge re-reads it.

    Returns the Delta operation metrics of the MERGE (rows updated/inserted).
    """
    from pyspark.sql import Window
    order = (F.col("source_row_no").desc_nulls_last()
             if "source_row_no" in delta_df.columns else F.col("order_id"))
    delta_df = (delta_df.withColumn("__rn", F.row_number().over(
        Window.partitionBy("order_id").orderBy(order)))
        .filter(F.col("__rn") == 1).drop("__rn"))
    target = DeltaTable.forPath(spark, target_path)
    moved = 0
    if partition_col is not None:
        target_cols = target.toDF().columns
        if partition_col not in target_cols or partition_col not in delta_df.columns:
            raise ValueError(
                f"partition_col {partition_col!r} must exist on both sides "
                f"(target: {target_cols}; feed: {delta_df.columns})")
        s_part, t_part = F.col(f"s.{partition_col}"), F.col(f"t.{partition_col}")
        differs = (s_part.isNull() != t_part.isNull()) | (s_part != t_part)
        moving_ids = [r["order_id"] for r in (
            delta_df.alias("s")
            .join(target.toDF().alias("t"), "order_id")
            .filter(differs)
            .select("s.order_id").distinct().collect())]
        if moving_ids:
            target.delete(F.col("order_id").isin(moving_ids))
            moved = len(moving_ids)
    condition = "t.order_id = s.order_id"
    if partition_col is not None:
        condition += f" AND t.{partition_col} = s.{partition_col}"
    (target.alias("t")
     .merge(delta_df.alias("s"), condition)
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())
    hist = DeltaTable.forPath(spark, target_path).history(1).collect()[0]
    metrics = hist["operationMetrics"] or {}
    out = {k: int(v) for k, v in metrics.items()}
    out["rows_deleted_partition_move"] = moved
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw", default="data/raw")
    ap.add_argument("--warehouse", default="data/warehouse")
    args = ap.parse_args()
    spark = get_spark("lakehouse-pipeline")
    counts = run_pipeline(spark, args.raw, args.warehouse)
    for k, v in counts.items():
        print(f"{k}: {v}")
    spark.stop()


if __name__ == "__main__":
    main()
