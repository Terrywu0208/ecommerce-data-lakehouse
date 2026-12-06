"""Scenario 4: schema evolution.

A new orders file arrives with an extra `discount_code` column. The
MERGE-based ingest must not crash: Delta schema evolution adds the column
to Silver, pre-existing rows read back with null discount_code, and the new
rows carry their codes.
"""

import csv
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse.backfill import ingest_orders_day
from lakehouse.gen_phase2 import write_evolved_orders, write_micro_batches
from lakehouse.pipeline import ORDERS_SCHEMA
from lakehouse.spark_session import get_spark

EVOLVED_SCHEMA = StructType(ORDERS_SCHEMA.fields + [
    StructField("discount_code", StringType()),
])


@pytest.fixture(scope="module")
def spark():
    s = get_spark("p2-test-schema", driver_memory="1g")
    yield s
    s.stop()


def test_schema_evolution_adds_discount_code(spark, tmp_path):
    raw = tmp_path / "raw"
    base_file = write_micro_batches(raw, n_batches=1, rows_per_batch=200)[0]
    silver = str(tmp_path / "silver_evolved")

    ingest_orders_day(spark, str(base_file), silver)
    before = spark.read.format("delta").load(silver)
    assert "discount_code" not in before.columns
    n_before = before.count()

    evolved_file = write_evolved_orders(raw, date(2024, 4, 2), n_rows=300,
                                        start_order_id=800_001)
    ingest_orders_day(spark, str(evolved_file), silver,
                      schema=EVOLVED_SCHEMA, merge_schema=True)

    after = spark.read.format("delta").load(silver)
    assert "discount_code" in after.columns
    assert after.count() == n_before + 300
    old = after.filter(F.col("order_id") < 800_001)
    assert old.filter(F.col("discount_code").isNotNull()).count() == 0
    with open(evolved_file, newline="") as f:
        expected = sum(1 for r in csv.reader(f)
                       if r and r[0] != "order_id" and r[6] != "")
    new = after.filter(F.col("order_id") >= 800_001)
    assert new.filter(F.col("discount_code").isNotNull()).count() == expected
    assert expected > 0
