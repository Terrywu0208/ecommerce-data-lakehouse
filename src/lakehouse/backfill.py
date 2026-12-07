"""Idempotent day-level ingest + partitioned Silver (Phase 2).

`ingest_orders_day` cleans one raw orders file with the usual DQ rules and
MERGEs it into Silver on `order_id`. Re-delivering the same file is a
no-op for the table contents (the MERGE rewrites rows with identical
values), and a late-arriving day lands exactly like an on-time one — so a
backfill (duplicates + late day) converges to the same Silver state as a
single clean run. This is the property scenario 3 tests.
"""

from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import dq
from lakehouse.pipeline import ORDERS_SCHEMA, _read_csv


def clean_orders_file(spark: SparkSession, csv_path: str,
                      schema=None) -> tuple[DataFrame, DataFrame]:
    """Read one orders CSV (optionally an evolved schema), type + DQ it.

    Returns (valid, quarantine) — the same split as the batch pipeline.
    The incremental path used to raise on any bad row, which let one bad
    row block a whole day and contradicted the batch pipeline's
    quarantine-and-proceed contract; both paths now behave identically.
    """
    raw = _read_csv(spark, csv_path, schema or ORDERS_SCHEMA)
    typed = raw.withColumn("order_ts", F.to_timestamp("order_ts"))
    return dq.apply_rules(typed)


def ingest_orders_day(spark: SparkSession, csv_path: str, silver_path: str,
                      schema=None, merge_schema: bool = False) -> dict:
    """MERGE one day file into Silver; create the table on first ingest.

    DQ-failing rows are appended to the quarantine table next to Silver
    (same layout as the batch pipeline) instead of blocking the day.
    """
    valid, bad = clean_orders_file(spark, csv_path, schema=schema)
    n_bad = bad.count()
    if n_bad:
        quarantine_path = str(Path(silver_path).parent / "quarantine")
        if DeltaTable.isDeltaTable(spark, quarantine_path):
            # Idempotency (round-2 review fix, key refined in round 3):
            # re-delivering the same file must not duplicate quarantine
            # rows either — the module's no-op-on-redelivery property
            # covers quarantine, not just Silver. The dedup key is
            # (order_id, source_row_no) with NULL order_ids coalesced:
            # keying on order_id alone suppressed genuinely distinct
            # later bad rows sharing an order_id, and a plain join key
            # never matches NULL order_ids (which the order_id_not_null
            # DQ rule now produces), so those duplicated every time.
            def _qkey(df):
                return df.withColumn(
                    "__qk", F.concat_ws(
                        "|", F.coalesce(F.col("order_id").cast("string"),
                                         F.lit("NULL")),
                        F.col("source_row_no").cast("string")))
            seen = (_qkey(spark.read.format("delta").load(quarantine_path))
                    .select("__qk").distinct())
            bad = (_qkey(bad).join(seen, on="__qk", how="left_anti")
                   .drop("__qk"))
            n_bad = bad.count()
        if n_bad:
            (bad.write.format("delta").mode("append")
             .option("mergeSchema", "true").save(quarantine_path))
    if not DeltaTable.isDeltaTable(spark, silver_path):
        valid.write.format("delta").mode("overwrite").save(silver_path)
        return {"created": True, "rows": valid.count(), "quarantined": n_bad}
    target = DeltaTable.forPath(spark, silver_path)
    merge = (target.alias("t")
             .merge(valid.alias("s"), "t.order_id = s.order_id")
             .whenMatchedUpdateAll()
             .whenNotMatchedInsertAll())
    if merge_schema:
        merge = merge.withSchemaEvolution()
    merge.execute()
    hist = DeltaTable.forPath(spark, silver_path).history(1).collect()[0]
    out = {k: int(v) for k, v in (hist["operationMetrics"] or {}).items()}
    out["quarantined"] = n_bad
    return out


def build_silver_partitioned(spark: SparkSession, bronze_path: str,
                             silver_path: str) -> dict[str, int]:
    """Silver orders partitioned by order_date (scenario 1).

    Same typing + DQ split as the Phase 1 pipeline; the clean rows are
    written with `partitionBy("order_date")` so a delta feed for one day
    only rewrites that day's files. Quarantine is written next to Silver
    (unpartitioned, as in Phase 1).
    """
    bronze = spark.read.format("delta").load(bronze_path)
    typed = (bronze
             .withColumn("order_ts", F.to_timestamp("order_ts"))
             .drop("_source_file", "_ingested_at"))
    silver, quarantine = dq.apply_rules(typed)
    silver = silver.withColumn("order_date", F.to_date("order_ts"))
    (silver.write.format("delta").mode("overwrite")
     .partitionBy("order_date").save(silver_path))
    quarantine_path = str(Path(silver_path).parent / "quarantine")
    quarantine.write.format("delta").mode("overwrite").save(quarantine_path)
    return {"silver_orders": silver.count(),
            "quarantine": quarantine.count()}
