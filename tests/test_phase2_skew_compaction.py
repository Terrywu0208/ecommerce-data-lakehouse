"""Scenarios 5 & 6 (correctness scale): skewed aggregation must give the
same answer with AQE off, AQE on and with salting; OPTIMIZE/VACUUM must not
change table contents, only the file layout."""

from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.gen_phase2 import generate_skewed_items, write_micro_batches
from lakehouse.pipeline import ITEMS_SCHEMA, ORDERS_SCHEMA, _read_csv
from lakehouse.spark_session import get_spark


@pytest.fixture(scope="module")
def spark():
    s = get_spark("p2-test-skew", driver_memory="1g",
                  extra_conf={
                      "spark.databricks.delta.retentionDurationCheck.enabled":
                      "false"})
    yield s
    s.stop()


def test_skew_aggregation_consistent_across_configs(spark, tmp_path):
    info = generate_skewed_items(tmp_path, n_items=20_000, n_products=50,
                                  hot_share=0.40)
    assert info["hot_share_actual"] > 0.35
    items = _read_csv(spark, info["file"], ITEMS_SCHEMA)

    def plain():
        return (items.groupBy("product_id")
                .agg(F.sum(F.col("quantity") * F.col("unit_price"))
                     .alias("rev"), F.count("*").alias("n")))

    def salted():
        s = items.withColumn("salt", (F.rand(42) * 16).cast("int"))
        p1 = (s.groupBy("product_id", "salt")
              .agg(F.sum(F.col("quantity") * F.col("unit_price")).alias("rev"),
                   F.count("*").alias("n")))
        return (p1.groupBy("product_id")
                .agg(F.sum("rev").alias("rev"), F.sum("n").alias("n")))

    results = {}
    for label, aqe, fn in [("off", "false", plain), ("on", "true", plain),
                           ("salted", "true", salted)]:
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        rows = {r["product_id"]: (round(r["rev"], 2), r["n"])
                for r in fn().collect()}
        results[label] = rows
    assert results["off"] == results["on"] == results["salted"]
    hot = results["off"][info["hot_product"]]
    assert hot[1] == info["hot_rows"]


def test_optimize_vacuum_preserves_rows(spark, tmp_path):
    files = write_micro_batches(tmp_path / "micro", n_batches=6,
                                rows_per_batch=100)
    table = str(tmp_path / "compact_me")

    def load(f):
        return (_read_csv(spark, str(f), ORDERS_SCHEMA)
                .withColumn("order_ts", F.to_timestamp("order_ts")))

    load(files[0]).write.format("delta").mode("overwrite").save(table)
    for f in files[1:]:
        load(f).write.format("delta").mode("append").save(table)

    def n_files():
        return len(list(Path(table).rglob("*.parquet")))

    before_files = n_files()
    before_rows = spark.read.format("delta").load(table).count()
    assert before_files >= 6

    dt = DeltaTable.forPath(spark, table)
    dt.optimize().executeCompaction()
    dt.vacuum(0)

    after_files = n_files()
    after_rows = spark.read.format("delta").load(table).count()
    assert after_rows == before_rows == 600
    assert after_files < before_files
