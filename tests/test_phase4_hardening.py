"""Phase-4 hardening tests: the production-shaped gaps a DE interviewer
would flag in the first three phases.

Covered here, one test per former red flag:
- Bronze data contract: a renamed producer column fails ingest loudly.
- Late-arriving dimension: an order whose customer has not landed goes
  to Gold orphans (not silently dropped), reconciliation still passes,
  and the order binds into the OBT once the dimension arrives.
- PII: Gold carries a pseudonymous customer_key, never name/email.
- Gold incremental refresh is checksum-identical to a full rebuild.
- Time travel: a corrupt batch merged into Silver is rolled back with
  Delta restoreToVersion and reconciliation passes again.

All DataFrames are read from files, per the repo's sandbox rule.
"""

import csv

import pytest
from pyspark.sql import functions as F

from lakehouse.backfill import ingest_orders_day
from lakehouse.generate_data import generate_all
from lakehouse.pipeline import (
    ContractError,
    _paths,
    build_gold,
    build_gold_incremental,
    build_gold_partition_refresh,
    load_bronze,
    run_pipeline,
)
from lakehouse.reconcile import reconcile
from lakehouse.rollback import restore_to_version, table_version
from lakehouse.spark_session import get_spark

ORDERS_PER_DAY = 200
N_DAYS = 2
MISSING_CUSTOMER = 999_999
NEW_ORDER = 9_000_001


@pytest.fixture(scope="module")
def spark():
    s = get_spark("phase4-tests", driver_memory="1g")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def fixture(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("phase4")
    raw, wh = base / "raw", base / "warehouse"
    generate_all(raw, seed=11, n_days=N_DAYS,
                 orders_per_day=ORDERS_PER_DAY, n_customers=200,
                 n_products=50, anomaly_rate=0.05,
                 delta_updates=0, delta_inserts=0)
    counts = run_pipeline(spark, raw, wh)
    return {"base": base, "raw": raw, "wh": wh, "counts": counts,
            "p": _paths(raw, wh)}


def _write_csv(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)
    return str(path)


def _gold_checksum(spark, path):
    df = spark.read.format("delta").load(path)
    agg = df.agg(F.count("*").alias("n"),
                 F.round(F.sum("line_total"), 2).alias("amt")).collect()[0]
    distinct = (df.select("order_id", "total_amount")
                .dropDuplicates(["order_id"])
                .agg(F.round(F.sum("total_amount"), 2).alias("amt"))
                .collect()[0])
    return agg["n"], float(agg["amt"]), float(distinct["amt"])


def test_bronze_contract_rejects_renamed_column(spark, fixture, tmp_path):
    raw = tmp_path / "raw_bad"
    import shutil
    shutil.copytree(fixture["raw"], raw)
    cust = raw / "customers" / "customers.csv"
    text = cust.read_text().replace("customer_name", "full_name", 1)
    cust.write_text(text)
    p = _paths(raw, tmp_path / "wh_bad")
    with pytest.raises(ContractError, match="customer_name"):
        load_bronze(spark, p)


def test_gold_has_no_direct_identifiers(spark, fixture):
    obt = spark.read.format("delta").load(fixture["p"]["gold_obt"])
    assert "customer_name" not in obt.columns
    assert "email" not in obt.columns
    assert "customer_key" in obt.columns
    row = obt.select("customer_key").first()
    assert len(row["customer_key"]) == 64  # SHA-256 hex


def test_late_arriving_dimension_orphans_then_binds(spark, fixture):
    p = fixture["p"]
    raw = fixture["raw"]
    # A clean order for a customer who has not landed yet, landed
    # through the normal batch path (new landing files, full re-ingest).
    _write_csv(
        raw / "orders" / "orders_2024-03-01.csv",
        ["order_id", "customer_id", "order_ts", "status", "total_amount",
         "source_row_no"],
        [[NEW_ORDER, MISSING_CUSTOMER, "2024-03-01 10:00:00", "completed",
          42.00, 1]])
    _write_csv(
        raw / "order_items" / "order_items_2024-03-01.csv",
        ["item_id", "order_id", "product_id", "quantity", "unit_price"],
        [[9_000_001, NEW_ORDER, 1, 2, 21.00]])
    from lakehouse.pipeline import build_silver
    load_bronze(spark, p)
    build_silver(spark, p)
    counts = build_gold(spark, p)
    orphans = spark.read.format("delta").load(p["gold_orphans"])
    assert counts["gold_orphans"] == 1
    assert orphans.collect()[0]["orphan_reason"] == "missing_customer"
    obt = spark.read.format("delta").load(p["gold_obt"])
    assert obt.filter(F.col("order_id") == NEW_ORDER).count() == 0
    # The orphan is accounted for, not lost: reconciliation still passes.
    assert reconcile(spark, fixture["raw"], fixture["wh"])["ok"]

    # The dimension lands (appended to the customers landing file); an
    # incremental Gold refresh binds the order and clears the orphan.
    cust_file = raw / "customers" / "customers.csv"
    with cust_file.open("a", newline="") as fh:
        csv.writer(fh).writerow(
            [MISSING_CUSTOMER, "Late Customer", "late@example.com", "US",
             "2024-03-01"])
    load_bronze(spark, p)
    counts = build_gold_incremental(spark, p, [NEW_ORDER])
    assert counts["gold_orphans"] == 0
    obt = spark.read.format("delta").load(p["gold_obt"])
    assert obt.filter(F.col("order_id") == NEW_ORDER).count() == 1


def test_gold_incremental_matches_full_rebuild(spark, fixture):
    p = fixture["p"]
    before = _gold_checksum(spark, p["gold_obt"])
    # Change one Silver order's amount via the production MERGE path.
    silver = spark.read.format("delta").load(p["silver_orders"])
    oid = silver.orderBy("order_id").first()["order_id"]
    row = silver.filter(F.col("order_id") == oid).collect()[0]
    feed_csv = _write_csv(
        fixture["base"] / "feed.csv",
        ["order_id", "customer_id", "order_ts", "status", "total_amount",
         "source_row_no"],
        [[oid, row["customer_id"], row["order_ts"].strftime("%Y-%m-%d %H:%M:%S"),
          row["status"], 999.99, row["source_row_no"]]])
    ingest_orders_day(spark, feed_csv, p["silver_orders"])
    build_gold_incremental(spark, p, [oid])
    incremental = _gold_checksum(spark, p["gold_obt"])
    build_gold(spark, p)
    full = _gold_checksum(spark, p["gold_obt"])
    assert incremental == full
    assert incremental != before  # the change really flowed through


def test_gold_partition_refresh_matches_full_rebuild(spark, fixture):
    p = fixture["p"]
    before = _gold_checksum(spark, p["gold_obt"])
    silver = spark.read.format("delta").load(p["silver_orders"])
    a_date = str(silver.agg(F.min(F.to_date("order_ts")).alias("d"))
                 .collect()[0]["d"])
    counts = build_gold_partition_refresh(spark, p, [a_date])
    assert counts["gold_obt"] == before[0]
    assert _gold_checksum(spark, p["gold_obt"]) == before


def test_restore_after_bad_batch(spark, fixture):
    p = fixture["p"]
    silver_path = p["silver_orders"]

    def silver_checksum():
        df = spark.read.format("delta").load(silver_path)
        agg = df.agg(F.count("*").alias("n"),
                     F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
        return agg["n"], float(agg["amt"])

    pre_version = table_version(spark, silver_path)
    pre = silver_checksum()
    # A "bad batch": amounts inflated 10x, delivered through the normal
    # ingest path (it passes DQ — corruption is not always a DQ failure,
    # which is exactly why rollback exists).
    silver = spark.read.format("delta").load(silver_path)
    rows = silver.limit(50).collect()
    bad_csv = _write_csv(
        fixture["base"] / "bad_batch.csv",
        ["order_id", "customer_id", "order_ts", "status", "total_amount",
         "source_row_no"],
        [[r["order_id"], r["customer_id"],
          r["order_ts"].strftime("%Y-%m-%d %H:%M:%S"), r["status"],
          round(r["total_amount"] * 10, 2), r["source_row_no"]]
         for r in rows])
    ingest_orders_day(spark, bad_csv, silver_path)
    assert silver_checksum() != pre
    new_version = restore_to_version(spark, silver_path, pre_version)
    assert new_version > pre_version  # restore is a new commit, not a rewrite
    assert silver_checksum() == pre
