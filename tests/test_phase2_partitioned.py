"""Scenario 1 (small scale): partitioned Silver + one-partition MERGE.

Asserts the structural claim behind the benchmark: a delta feed that only
touches one order_date partition rewrites far fewer rows than the whole
table (Delta metric numTargetRowsCopied), unlike the Phase 1 unpartitioned
table where 187k of 197k rows were copied.
"""

import glob
from datetime import date

import pytest
from pyspark.sql import functions as F

from lakehouse.backfill import build_silver_partitioned
from lakehouse.gen_phase2 import write_partition_feed
from lakehouse.generate_data import generate_all
from lakehouse.pipeline import ORDERS_SCHEMA, _read_csv, apply_delta_merge, clean_delta_feed
from lakehouse.spark_session import get_spark


@pytest.fixture(scope="module")
def spark():
    s = get_spark("p2-test-partitioned", driver_memory="1g")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def setup(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("p2part")
    raw, wh = base / "raw", base / "wh"
    gt = generate_all(raw, seed=11, n_days=3, orders_per_day=2_000,
                      n_customers=500, n_products=50, anomaly_rate=0.0,
                      delta_updates=10, delta_inserts=10, write_items=False)
    bronze_path = str(wh / "bronze" / "orders")
    bronze = (_read_csv(spark, str(raw / "orders"), ORDERS_SCHEMA)
              .withColumn("_source_file", F.input_file_name())
              .withColumn("_ingested_at", F.current_timestamp()))
    bronze.write.format("delta").mode("overwrite").save(bronze_path)
    silver_path = str(wh / "silver_part" / "orders")
    counts = build_silver_partitioned(spark, bronze_path, silver_path)
    feed_info = write_partition_feed(raw, date(2024, 3, 2), 200, 100, seed=3)
    return {"raw": raw, "wh": wh, "gt": gt, "silver": silver_path,
            "counts": counts, "feed": feed_info}


def test_partitioned_silver_layout(spark, setup):
    df = spark.read.format("delta").load(setup["silver"])
    assert "order_date" in df.columns
    assert df.count() == setup["gt"]["clean_order_rows"]
    days = {r["order_date"].isoformat()
            for r in df.select("order_date").distinct().collect()}
    assert days == {"2024-03-01", "2024-03-02", "2024-03-03"}


def test_one_partition_merge_copies_few_rows(spark, setup):
    target = str(setup["wh"] / "merge_target")
    (spark.read.format("delta").load(setup["silver"])
     .write.format("delta").mode("overwrite")
     .partitionBy("order_date").save(target))
    feed_file = sorted(glob.glob(
        str(setup["raw"] / "orders_delta_partition" / "*.csv")))[0]
    feed = clean_delta_feed(spark, feed_file) \
        .withColumn("order_date", F.to_date("order_ts"))
    before = spark.read.format("delta").load(target).count()
    metrics = apply_delta_merge(spark, target, feed)

    merged = spark.read.format("delta").load(target)
    assert merged.count() == before + setup["feed"]["inserts"]
    assert metrics["numTargetRowsInserted"] == setup["feed"]["inserts"]
    assert metrics["numTargetRowsUpdated"] == setup["feed"]["updates"]
    # the whole point of partitioning: only the touched partition's files
    # are rewritten, so copied (unchanged-but-rewritten) rows must be well
    # under the full table size
    total = setup["gt"]["clean_order_rows"]
    assert metrics["numTargetRowsCopied"] < total // 2, metrics
    # updates landed on the right day only
    day2 = merged.filter(F.col("order_date") == date(2024, 3, 2))
    assert day2.count() == 2_000 + setup["feed"]["inserts"]
