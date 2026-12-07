"""Scenario 2: CDC apply (orders MERGE incl. DELETE), customers SCD Type 2,
and cross-layer reconciliation (incl. catching a dropped batch)."""

import shutil

import pytest
from pyspark.sql import functions as F

from lakehouse.cdc import (
    apply_customers_cdc_scd2,
    apply_orders_cdc,
    build_customer_scd2_initial,
    read_orders_cdc,
)
from lakehouse.gen_phase2 import generate_cdc
from lakehouse.generate_data import generate_all
from lakehouse.pipeline import run_pipeline
from lakehouse.reconcile import ReconciliationError, reconcile
from lakehouse.spark_session import get_spark


@pytest.fixture(scope="module")
def spark():
    s = get_spark("p2-test-cdc", driver_memory="1g")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def fixture(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("p2cdc")
    raw, wh = base / "raw", base / "wh"
    generate_all(raw, seed=21, n_days=2, orders_per_day=300,
                 n_customers=100, n_products=20, anomaly_rate=0.0,
                 delta_updates=0, delta_inserts=0)
    counts = run_pipeline(spark, raw, wh)
    cdc_dir = base / "cdc"
    truth = generate_cdc(raw, cdc_dir, n_order_updates=30,
                         n_order_inserts=20, n_order_deletes=10,
                         n_customer_changes=15)
    return {"base": base, "raw": raw, "wh": wh, "counts": counts,
            "cdc_dir": cdc_dir, "truth": truth}


def test_orders_cdc_merge_with_delete(spark, fixture):
    target = str(fixture["base"] / "cdc_silver")
    (spark.read.format("delta").load(str(fixture["wh"] / "silver" / "orders"))
     .write.format("delta").mode("overwrite").save(target))
    before = spark.read.format("delta").load(target).count()
    truth = fixture["truth"]

    cdc = read_orders_cdc(spark, str(fixture["cdc_dir"] / "orders_cdc.csv"))
    metrics = apply_orders_cdc(spark, target, cdc)
    after = spark.read.format("delta").load(target)

    assert after.count() == before - truth["order_deletes"] \
        + truth["order_inserts"]
    assert metrics["numTargetRowsDeleted"] == truth["order_deletes"]
    assert metrics["numTargetRowsInserted"] == truth["order_inserts"]
    assert metrics["numTargetRowsUpdated"] == truth["order_updates"]
    ids = {r["order_id"] for r in after.select("order_id").collect()}
    assert not (set(truth["delete_order_ids"]) & ids)
    assert set(truth["insert_order_ids"]) <= ids


def test_customers_scd2_keeps_history(spark, fixture):
    target = str(fixture["base"] / "customers_scd2")
    n0 = build_customer_scd2_initial(
        spark, str(fixture["raw"] / "customers" / "customers.csv"), target)
    stats = apply_customers_cdc_scd2(
        spark, target, str(fixture["cdc_dir"] / "customers_cdc.csv"))
    truth = fixture["truth"]
    assert stats["customers_changed"] == truth["customer_changes"]

    table = spark.read.format("delta").load(target)
    assert table.count() == n0 + truth["customer_changes"]
    changed_id = truth["changed_customer_ids"][0]
    versions = (table.filter(F.col("customer_id") == changed_id)
                .orderBy("effective_date").collect())
    assert len(versions) == 2
    old, new = versions
    assert old["is_current"] is False and old["expiry_date"] is not None
    assert new["is_current"] is True and new["expiry_date"] is None
    assert old["expiry_date"] < new["effective_date"]
    assert old["country"] != new["country"]
    # every customer has exactly one current version
    bad = (table.filter(F.col("is_current"))
           .groupBy("customer_id").count().filter(F.col("count") != 1).count())
    assert bad == 0


def test_customers_scd2_reapply_is_idempotent(spark, fixture):
    """Regression (round-1 review): re-delivering the same CDC feed must
    not expire-and-reappend — history and current versions stay put."""
    target = str(fixture["base"] / "customers_scd2_idem")
    build_customer_scd2_initial(
        spark, str(fixture["raw"] / "customers" / "customers.csv"), target)
    feed = str(fixture["cdc_dir"] / "customers_cdc.csv")
    apply_customers_cdc_scd2(spark, target, feed)
    n_after_first = spark.read.format("delta").load(target).count()
    stats2 = apply_customers_cdc_scd2(spark, target, feed)
    table = spark.read.format("delta").load(target)
    assert stats2["customers_changed"] == 0
    assert table.count() == n_after_first
    bad = (table.filter(F.col("is_current"))
           .groupBy("customer_id").count().filter(F.col("count") != 1).count())
    assert bad == 0


def test_customers_scd2_delete_expires_without_new_version(spark, fixture,
                                                          tmp_path):
    target = str(fixture["base"] / "customers_scd2_del")
    build_customer_scd2_initial(
        spark, str(fixture["raw"] / "customers" / "customers.csv"), target)
    feed = tmp_path / "customers_cdc_delete.csv"
    feed.write_text(
        "customer_id,customer_name,email,country,signup_date,op,event_ts\n"
        "1,,,,,D,2024-06-01 00:00:00\n")
    stats = apply_customers_cdc_scd2(spark, target, str(feed))
    assert stats["customers_deleted"] == 1
    table = spark.read.format("delta").load(target)
    rows = table.filter(F.col("customer_id") == 1).collect()
    assert len(rows) == 1  # expired in place, no new version appended
    assert rows[0]["is_current"] is False
    assert rows[0]["expiry_date"] is not None


def test_reconcile_passes_on_full_pipeline(spark, fixture):
    report = reconcile(spark, fixture["raw"], fixture["wh"])
    assert report["ok"] is True
    assert report["layers"]["source"]["rows"] \
        == report["layers"]["bronze"]["rows"]


def test_reconcile_catches_dropped_batch(spark, fixture, tmp_path):
    # rebuild a warehouse from a raw dir missing the second day's orders
    partial_raw = tmp_path / "raw_partial"
    shutil.copytree(fixture["raw"], partial_raw)
    day2 = sorted((partial_raw / "orders").glob("orders_*.csv"))[1]
    day2.unlink()
    partial_wh = tmp_path / "wh_partial"
    run_pipeline(spark, partial_raw, partial_wh)
    # reconcile the partial warehouse against the FULL source: must fail
    with pytest.raises(ReconciliationError):
        reconcile(spark, fixture["raw"], partial_wh)


def test_customers_scd2_delete_wins_over_earlier_insert_same_feed(
        spark, fixture, tmp_path):
    """Regression (round-2 review): the latest event per customer across
    ALL ops decides. An earlier insert in the same feed must not
    resurrect a customer whose latest event is a delete."""
    target = str(fixture["base"] / "customers_scd2_crossop")
    build_customer_scd2_initial(
        spark, str(fixture["raw"] / "customers" / "customers.csv"), target)
    feed = tmp_path / "customers_cdc_crossop.csv"
    feed.write_text(
        "customer_id,customer_name,email,country,signup_date,op,event_ts\n"
        "1,Name One,one@example.com,ZZ,2020-01-01,U,2024-05-01 00:00:00\n"
        "1,,,,,D,2024-06-01 00:00:00\n")
    stats = apply_customers_cdc_scd2(spark, target, str(feed))
    assert stats["customers_changed"] == 0
    assert stats["customers_deleted"] == 1
    table = spark.read.format("delta").load(target)
    rows = table.filter(F.col("customer_id") == 1).collect()
    assert len(rows) == 1  # original version, expired; no resurrection
    assert rows[0]["is_current"] is False


def test_customers_scd2_stale_delete_is_skipped(spark, fixture, tmp_path):
    """Regression (round-2 review): a delete dated on/before the current
    version's effective_date must not expire the newer version (that
    produced expiry_date < effective_date)."""
    target = str(fixture["base"] / "customers_scd2_staledel")
    build_customer_scd2_initial(
        spark, str(fixture["raw"] / "customers" / "customers.csv"), target)
    feed = tmp_path / "customers_cdc_stale_delete.csv"
    feed.write_text(
        "customer_id,customer_name,email,country,signup_date,op,event_ts\n"
        "1,,,,,D,2023-06-01 00:00:00\n")  # before initial effective 2024-01-01
    stats = apply_customers_cdc_scd2(spark, target, str(feed))
    assert stats["customers_deleted"] == 0
    table = spark.read.format("delta").load(target)
    row = table.filter(F.col("customer_id") == 1).collect()[0]
    assert row["is_current"] is True
    assert row["expiry_date"] is None


def test_customers_scd2_stale_update_after_delete_does_not_resurrect(
        spark, fixture, tmp_path):
    """Regression (round-3 review): a stale, never-applied update dated
    inside an expired version's interval, delivered AFTER a delete, must
    be skipped — the current-version guard alone passed it because a
    deleted customer has no current version."""
    target = str(fixture["base"] / "customers_scd2_stale_after_del")
    build_customer_scd2_initial(
        spark, str(fixture["raw"] / "customers" / "customers.csv"), target)
    delete_feed = tmp_path / "cdc_del_first.csv"
    delete_feed.write_text(
        "customer_id,customer_name,email,country,signup_date,op,event_ts\n"
        "1,,,,,D,2024-06-01 00:00:00\n")
    apply_customers_cdc_scd2(spark, target, str(delete_feed))
    stale_feed = tmp_path / "cdc_stale_u.csv"
    stale_feed.write_text(
        "customer_id,customer_name,email,country,signup_date,op,event_ts\n"
        "1,Name One,one@example.com,ZZ,2020-01-01,U,2024-03-01 00:00:00\n")
    stats = apply_customers_cdc_scd2(spark, target, str(stale_feed))
    assert stats["customers_changed"] == 0
    table = spark.read.format("delta").load(target)
    rows = table.filter(F.col("customer_id") == 1).collect()
    assert len(rows) == 1
    assert rows[0]["is_current"] is False  # still deleted, not resurrected
