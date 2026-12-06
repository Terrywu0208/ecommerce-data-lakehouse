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
                      schema=None) -> DataFrame:
    """Read one orders CSV (optionally an evolved schema), type + DQ it."""
    raw = _read_csv(spark, csv_path, schema or ORDERS_SCHEMA)
    typed = raw.withColumn("order_ts", F.to_timestamp("order_ts"))
    valid, bad = dq.apply_rules(typed)
    n_bad = bad.count()
    if n_bad:
        raise ValueError(f"{csv_path}: {n_bad} rows failing DQ rules")
    return valid


def ingest_orders_day(spark: SparkSession, csv_path: str, silver_path: str,
                      schema=None, merge_schema: bool = False) -> dict:
    """MERGE one day file into Silver; create the table on first ingest."""
    valid = clean_orders_file(spark, csv_path, schema=schema)
    if not DeltaTable.isDeltaTable(spark, silver_path):
        valid.write.format("delta").mode("overwrite").save(silver_path)
        return {"created": True, "rows": valid.count()}
    target = DeltaTable.forPath(spark, silver_path)
    cols = valid.columns
    merge = (target.alias("t")
             .merge(valid.alias("s"), "t.order_id = s.order_id")
             .whenMatchedUpdateAll()
             .whenNotMatchedInsertAll())
    if merge_schema:
        merge = merge.withSchemaEvolution()
    merge.execute()
    hist = DeltaTable.forPath(spark, silver_path).history(1).collect()[0]
    return {k: int(v) for k, v in (hist["operationMetrics"] or {}).items()}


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
