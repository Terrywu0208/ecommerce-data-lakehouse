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
from pyspark.sql.types import LongType, StringType, StructField, StructType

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


_ATTRS = ["customer_name", "email", "country", "signup_date"]


def apply_customers_cdc_scd2(spark: SparkSession, target_path: str,
                             cdc_csv: str) -> dict[str, int]:
    """Apply a customers CDC feed as SCD Type 2 — idempotently.

    Step 1 (MERGE): expire the current version of every changed customer.
    Step 2 (append): insert the new version as current, effective on the
    event date. Unchanged customers keep exactly one (current) version.

    Idempotency / ordering guards (round-1 review fix — the original
    version expired and re-appended unconditionally, so re-delivering
    the same feed corrupted history, and a stale event could back-date
    over a newer version):
    - A change whose (customer_id, effective_date, attributes) already
      exists as a version is skipped: it was already applied.
    - A change whose event date is <= the current version's
      effective_date (and is not that identical version) is stale and
      skipped.
    - op = 'D' expires the current version and appends nothing.

    Round-2 review fixes:
    - Cross-op ordering: the latest event per customer is chosen across
      ALL ops first, and only that event is applied. Splitting deletes
      and inserts first (the round-1 shape) resurrected a customer whose
      latest event was a delete but who also had an earlier insert in
      the same feed.
    - Deletes carry the same stale guard as changes: a delete dated on
      or before the current version's effective_date is skipped, instead
      of expiring the newer version with expiry_date < effective_date.
      `customers_deleted` counts versions actually expired.
    - Round-3: a change dated inside an *expired* version's interval
      (e.g. a stale update delivered after a delete) is also skipped —
      the current-version guard alone let it resurrect the customer
      with overlapping validity ranges.
    - Known limits, by design: the SCD is date-grained, so a second
      change for a customer on the same day as the current version (in a
      later feed) is treated as stale and skipped; and when one feed
      carries several events for a customer, only the latest becomes a
      version (intermediate same-feed states are not materialised).
    """
    raw = (spark.read.option("header", True).schema(CDC_CUSTOMER_SCHEMA)
           .csv(cdc_csv)
           .withColumn("event_ts", F.to_timestamp("event_ts")))
    target = DeltaTable.forPath(spark, target_path)
    existing = target.toDF()
    current0 = (existing.filter(F.col("is_current"))
                .select("customer_id",
                        F.col("effective_date").alias("cur_eff")))

    # Latest event per customer across all ops — applied exclusively.
    latest = _latest_per_key(raw, "customer_id")

    # --- deletes: expire current only if newer than the current version ---
    deletes = (latest.filter(F.col("op") == "D")
               .select("customer_id",
                       F.to_date("event_ts").alias("change_date"))
               .join(current0, on="customer_id", how="inner")
               .filter(F.col("change_date") > F.col("cur_eff"))
               .drop("cur_eff"))
    delete_ids = deletes.select("customer_id", "change_date")
    n_deletes = delete_ids.count()
    if n_deletes:
        (target.alias("t")
         .merge(delete_ids.alias("s"),
                "t.customer_id = s.customer_id AND t.is_current = true")
         .whenMatchedUpdate(set={
             "expiry_date": F.expr("date_sub(s.change_date, 1)"),
             "is_current": F.lit(False)})
         .execute())

    # --- inserts/updates, filtered to genuinely new changes ---
    changes = (latest.filter(F.col("op").isin("I", "U"))
               .withColumn("change_date", F.to_date("event_ts")))
    n_raw_changes = changes.count()

    applied = existing.select(
        "customer_id", F.col("effective_date").alias("change_date"),
        *_ATTRS)
    fresh = changes.join(applied,
                         on=["customer_id", "change_date"] + _ATTRS,
                         how="left_anti")
    current = (existing.filter(F.col("is_current"))
               .select("customer_id",
                       F.col("effective_date").alias("cur_eff")))
    fresh = (fresh.join(current, on="customer_id", how="left")
             .filter(F.col("cur_eff").isNull()
                     | (F.col("change_date") > F.col("cur_eff")))
             .drop("cur_eff"))
    # Round-3 review fix: the guard above only compares against a
    # *current* version, so after a delete (no current row) a stale,
    # never-applied change dated inside an expired version's interval
    # passed and resurrected the customer with overlapping ranges.
    # Skip any change whose date falls inside ANY existing version's
    # [effective_date, expiry_date] interval.
    intervals = existing.filter(~F.col("is_current")).select(
        "customer_id",
        F.col("effective_date").alias("iv_start"),
        F.coalesce(F.col("expiry_date"),
                   F.lit("9999-12-31").cast("date")).alias("iv_end"))
    in_interval = (fresh.join(intervals, on="customer_id", how="inner")
                   .filter((F.col("change_date") >= F.col("iv_start"))
                           & (F.col("change_date") <= F.col("iv_end")))
                   .select("customer_id", "change_date").distinct())
    fresh = fresh.join(in_interval, on=["customer_id", "change_date"],
                       how="left_anti")
    n_changes = fresh.count()
    skipped = n_raw_changes - n_changes

    change_ids = fresh.select("customer_id", "change_date")
    if n_changes:
        (target.alias("t")
         .merge(change_ids.alias("s"),
                "t.customer_id = s.customer_id AND t.is_current = true")
         .whenMatchedUpdate(set={
             "expiry_date": F.expr("date_sub(s.change_date, 1)"),
             "is_current": F.lit(False)})
         .execute())

    new_versions = (fresh
                    .withColumn("effective_date", F.col("change_date"))
                    .withColumn("expiry_date", F.lit(None).cast("date"))
                    .withColumn("is_current", F.lit(True))
                    .select("customer_id", "customer_name", "email", "country",
                            "signup_date", "effective_date", "expiry_date",
                            "is_current"))
    if n_changes:
        new_versions.write.format("delta").mode("append").save(target_path)
    return {"customers_changed": n_changes,
            "customers_deleted": n_deletes,
            "changes_skipped": skipped,
            "new_versions_inserted": n_changes}
