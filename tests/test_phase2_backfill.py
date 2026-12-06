"""Scenario 3: idempotent backfill.

Silver/Gold built by ingesting day files one by one — with day 2 delivered
twice and day 3 arriving late — must be identical (row count + amount
checksum) to the single-run pipeline baseline.
"""

import glob

import pytest
from pyspark.sql import functions as F

from lakehouse.backfill import ingest_orders_day
from lakehouse.generate_data import generate_all
from lakehouse.pipeline import _paths, build_gold, load_bronze, run_pipeline
from lakehouse.spark_session import get_spark


@pytest.fixture(scope="module")
def spark():
    s = get_spark("p2-test-backfill", driver_memory="1g")
    yield s
    s.stop()


def _checksum(spark, path, gold=False):
    df = spark.read.format("delta").load(path)
    if gold:
        agg = df.agg(F.count("*").alias("n"),
                     F.round(F.sum("line_total"), 2).alias("amt")).collect()[0]
    else:
        agg = df.agg(F.count("*").alias("n"),
                     F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
    return agg["n"], float(agg["amt"])


@pytest.fixture(scope="module")
def fixture(tmp_path_factory):
    base = tmp_path_factory.mktemp("p2bf")
    raw = base / "raw"
    generate_all(raw, seed=31, n_days=3, orders_per_day=300,
                 n_customers=100, n_products=20, anomaly_rate=0.0,
                 delta_updates=0, delta_inserts=0)
    return {"base": base, "raw": raw}


def test_backfill_with_duplicate_and_late_day_matches_baseline(spark, fixture):
    raw = fixture["raw"]
    # baseline: one clean pipeline run
    wh_base = fixture["base"] / "wh_base"
    run_pipeline(spark, raw, wh_base)
    p_base = _paths(raw, wh_base)
    base_silver = _checksum(spark, p_base["silver_orders"])
    base_gold = _checksum(spark, p_base["gold_obt"], gold=True)

    # backfill run: bronze as usual, silver built day by day
    wh_bf = fixture["base"] / "wh_bf"
    p_bf = _paths(raw, wh_bf)
    load_bronze(spark, p_bf)
    day_files = sorted(glob.glob(str(raw / "orders" / "orders_*.csv")))
    assert len(day_files) == 3
    silver = p_bf["silver_orders"]
    ingest_orders_day(spark, day_files[0], silver)          # day 1
    ingest_orders_day(spark, day_files[1], silver)          # day 2
    ingest_orders_day(spark, day_files[1], silver)          # day 2 again (dup)
    ingest_orders_day(spark, day_files[2], silver)          # day 3, late
    build_gold(spark, p_bf)

    assert _checksum(spark, silver) == base_silver
    assert _checksum(spark, p_bf["gold_obt"], gold=True) == base_gold
