"""Change Data Capture application (Phase 2, scenario 2).

Orders: a CDC feed with op in {I, U, D} and event_ts is applied to the
Silver orders Delta table with a single MERGE — matched+D deletes,
matched+U updates, unmatched+I/U inserts. When a feed contains several
events for the same key, only the latest event_ts is applied.

Customers: the same style of feed drives an SCD Type 2 dimension. A change
expires the current version (expiry_date = day before the change,
is_current = false) and appends a new current version, so history is kept.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

from lakehouse.pipeline import ORDERS_SCHEMA

CDC_ORDERS_SCHEMA = StructType(ORDERS_SCHEMA.fields + [
    StructField("op", StringType()),
    StructField("event_ts", StringType()),
])

CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", LongType()),
    StructField("customer_name", StringType()),
    StructField("email", StringType()),
    StructField("country", StringType()),
    StructField("signup_date", StringType()),
])

CDC_CUSTOMER_SCHEMA = StructType(CUSTOMER_SCHEMA.fields + [
    StructField("op", StringType()),
    StructField("event_ts", StringType()),
])


def _latest_per_key(df: DataFrame, key: str) -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.col("event_ts").desc(),
                                        F.col("source_row_no").desc()
                                        if "source_row_no" in df.columns
                                        else F.col("event_ts").desc())
    return (df.withColumn("__rn", F.row_number().over(w))
            .filter(F.col("__rn") == 1).drop("__rn"))


def read_orders_cdc(spark: SparkSession, path: str) -> DataFrame:
    raw = spark.read.option("header", True).schema(CDC_ORDERS_SCHEMA).csv(path)
    typed = (raw.withColumn("order_ts", F.to_timestamp("order_ts"))
             .withColumn("event_ts", F.to_timestamp("event_ts")))
    return _latest_per_key(typed, "order_id")


def apply_orders_cdc(spark: SparkSession, target_path: str,
                     cdc_df: DataFrame) -> dict[str, int]:
    """MERGE a deduplicated orders CDC feed into Silver (incl. DELETE)."""
    target = DeltaTable.forPath(spark, target_path)
    src = cdc_df.drop("op", "event_ts")
    (target.alias("t")
     .merge(cdc_df.alias("s"), "t.order_id = s.order_id")
     .whenMatchedDelete(condition="s.op = 'D'")
     .whenMatchedUpdate(condition="s.op = 'U'",
                        set={c: F.col(f"s.{c}") for c in src.columns})
     .whenNotMatchedInsert(condition="s.op != 'D'",
                           values={c: F.col(f"s.{c}") for c in src.columns})
     .execute())
    hist = DeltaTable.forPath(spark, target_path).history(1).collect()[0]
    return {k: int(v) for k, v in (hist["operationMetrics"] or {}).items()}


def build_customer_scd2_initial(spark: SparkSession, customers_csv: str,
                                target_path: str,
                                effective: str = "2024-01-01") -> int:
    """Create the SCD2 customer table from the base customers file."""
    df = (spark.read.option("header", True).schema(CUSTOMER_SCHEMA)
          .csv(customers_csv)
          .withColumn("effective_date", F.to_date(F.lit(effective)))
          .withColumn("expiry_date", F.lit(None).cast("date"))
          .withColumn("is_current", F.lit(True)))
    df.write.format("delta").mode("overwrite").save(target_path)
    return df.count()


def apply_customers_cdc_scd2(spark: SparkSession, target_path: str,
                             cdc_csv: str) -> dict[str, int]:
    """Apply a customers CDC feed as SCD Type 2.

    Step 1 (MERGE): expire the current version of every changed customer.
    Step 2 (append): insert the new version as current, effective on the
    event date. Unchanged customers keep exactly one (current) version.
    """
    raw = (spark.read.option("header", True).schema(CDC_CUSTOMER_SCHEMA)
           .csv(cdc_csv)
           .withColumn("event_ts", F.to_timestamp("event_ts")))
    changes = _latest_per_key(raw.filter(F.col("op").isin("I", "U")),
                              "customer_id")
    change_ids = changes.select("customer_id",
                                F.to_date("event_ts").alias("change_date"))
    n_changes = change_ids.count()

    target = DeltaTable.forPath(spark, target_path)
    (target.alias("t")
     .merge(change_ids.alias("s"),
            "t.customer_id = s.customer_id AND t.is_current = true")
     .whenMatchedUpdate(set={
         "expiry_date": F.expr("date_sub(s.change_date, 1)"),
         "is_current": F.lit(False)})
     .execute())

    new_versions = (changes
                    .withColumn("effective_date", F.to_date("event_ts"))
                    .withColumn("expiry_date", F.lit(None).cast("date"))
                    .withColumn("is_current", F.lit(True))
                    .select("customer_id", "customer_name", "email", "country",
                            "signup_date", "effective_date", "expiry_date",
                            "is_current"))
    new_versions.write.format("delta").mode("append").save(target_path)
    return {"customers_changed": n_changes,
            "new_versions_inserted": new_versions.count()}
