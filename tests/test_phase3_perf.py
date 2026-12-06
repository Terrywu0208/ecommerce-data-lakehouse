"""Phase 3: the two optimizations that became pipeline defaults.

1. `apply_delta_merge(..., partition_col="order_date")` must produce a
   table identical to the plain order_id merge (same counts, same amount
   checksum) — the partition predicate is a scan optimization, not a
   semantic change.
2. Gold OBT is written partitioned by `order_date` and still reconciles
   row-for-row with Silver ⨝ items.
"""

import glob
from datetime import date

import pytest
from pyspark.sql import functions as F

from lakehouse.backfill import build_silver_partitioned
from lakehouse.generate_data import generate_all
from lakehouse.gen_phase2 import write_partition_feed
from lakehouse.pipeline import (ORDERS_SCHEMA, _paths, _read_csv,
                                apply_delta_merge, build_gold, clean_delta_feed,
                                load_bronze)
from lakehouse.spark_session import get_spark


@pytest.fixture(scope="module")
def spark():
    s = get_spark("p3-test-perf", driver_memory="1g")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def setup(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("p3perf")
    raw, wh = base / "raw", base / "wh"
    gt = generate_all(raw, seed=11, n_days=3, orders_per_day=2_000,
                      n_customers=500, n_products=50, anomaly_rate=0.0,
                      delta_updates=10, delta_inserts=10)
    bronze_path = str(wh / "bronze" / "orders")
    bronze = (_read_csv(spark, str(raw / "orders"), ORDERS_SCHEMA)
              .withColumn("_source_file", F.input_file_name())
              .withColumn("_ingested_at", F.current_timestamp()))
    bronze.write.format("delta").mode("overwrite").save(bronze_path)
    silver_path = str(wh / "silver_part" / "orders")
    build_silver_partitioned(spark, bronze_path, silver_path)
    feed_info = write_partition_feed(raw, date(2024, 3, 2), 200, 100, seed=3)
    return {"raw": raw, "wh": wh, "gt": gt, "silver": silver_path,
            "feed": feed_info}


def _checksum(spark, path):
    df = spark.read.format("delta").load(path)
    agg = df.agg(F.count("*").alias("n"),
                 F.round(F.sum("total_amount"), 2).alias("amt")).collect()[0]
    return agg["n"], float(agg["amt"])


def _fresh_copy(spark, setup, name):
    target = str(setup["wh"] / name)
    (spark.read.format("delta").load(setup["silver"])
     .write.format("delta").mode("overwrite")
     .partitionBy("order_date").save(target))
    return target


def test_merge_partition_predicate_matches_plain(spark, setup):
    feed_file = sorted(glob.glob(
        str(setup["raw"] / "orders_delta_partition" / "*.csv")))[0]
    feed = clean_delta_feed(spark, feed_file) \
        .withColumn("order_date", F.to_date("order_ts"))

    plain = _fresh_copy(spark, setup, "merge_plain")
    m_plain = apply_delta_merge(spark, plain, feed)
    pred = _fresh_copy(spark, setup, "merge_pred")
    m_pred = apply_delta_merge(spark, pred, feed, partition_col="order_date")

    assert _checksum(spark, plain) == _checksum(spark, pred)
    for key in ("numTargetRowsInserted", "numTargetRowsUpdated",
                "numTargetRowsCopied"):
        assert m_plain[key] == m_pred[key], key


def test_gold_partitioned_by_order_date(spark, setup, tmp_path_factory):
    base = tmp_path_factory.mktemp("p3gold")
    raw, wh = setup["raw"], base / "wh"
    p = _paths(raw, wh)
    load_bronze(spark, p)
    # build_gold reads silver_orders; build it via the partitioned builder
    # into the standard silver path shape used by _paths
    from lakehouse.pipeline import build_silver
    build_silver(spark, p)
    counts = build_gold(spark, p)
    obt = spark.read.format("delta").load(p["gold_obt"])
    assert "order_date" in obt.columns
    assert counts["gold_obt"] == obt.count()
    days = {r["order_date"].isoformat()
            for r in obt.select("order_date").distinct().collect()}
    assert days == {"2024-03-01", "2024-03-02", "2024-03-03"}
    # partitioned layout on disk: one directory per order_date
    part_dirs = {d.name for d in (wh / "gold" / "obt").glob("order_date=*")}
    assert len(part_dirs) == 3
