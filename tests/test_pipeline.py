"""End-to-end tests on a small generated fixture.

The fixture uses the real generator with a high anomaly rate, so ground truth
counts are large enough to assert exactly. All Spark DataFrames are read from
files (never built from Python lists) — the pipeline only ever touches files.
"""

import glob
import json

import pytest
from pyspark.sql import functions as F

from lakehouse.generate_data import generate_all
from lakehouse.pipeline import apply_delta_merge, clean_delta_feed, run_pipeline
from lakehouse.spark_session import get_spark

ORDERS_PER_DAY = 200
N_DAYS = 2
ANOMALY_RATE = 0.05  # 10 rows per anomaly type per daily file


@pytest.fixture(scope="module")
def spark():
    s = get_spark("lakehouse-tests", driver_memory="1g")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def fixture(tmp_path_factory):
    base = tmp_path_factory.mktemp("lakehouse")
    raw = base / "raw"
    wh = base / "warehouse"
    gt = generate_all(raw, seed=7, n_days=N_DAYS,
                      orders_per_day=ORDERS_PER_DAY, n_customers=200,
                      n_products=50, anomaly_rate=ANOMALY_RATE,
                      delta_updates=20, delta_inserts=20)
    return {"base": base, "raw": raw, "wh": wh, "gt": gt}


@pytest.fixture(scope="module")
def counts(spark, fixture):
    return run_pipeline(spark, fixture["raw"], fixture["wh"])


def test_pipeline_end_to_end(counts, fixture):
    gt = fixture["gt"]
    assert counts["bronze_orders"] == gt["order_rows_written"]
    assert counts["bronze_items"] == gt["item_rows_written"]
    assert counts["silver_orders"] + counts["quarantine"] == gt["order_rows_written"]
    assert counts["silver_orders"] == gt["clean_order_rows"]
    assert counts["gold_obt"] > 0


def test_quarantine_matches_ground_truth(spark, counts, fixture):
    gt = fixture["gt"]
    assert counts["quarantine"] == gt["total_anomalous"]
    q = spark.read.format("delta").load(str(fixture["wh"] / "silver" / "quarantine"))
    by_rule = (q.withColumn("rule", F.explode("dq_failures"))
               .groupBy("rule").count().collect())
    got = {r["rule"]: r["count"] for r in by_rule}
    assert got["customer_id_not_null"] == gt["anomalous"]["null_customer_id"]
    assert got["amount_not_negative"] == gt["anomalous"]["negative_amount"]
    assert got["order_ts_in_range"] == gt["anomalous"]["bad_timestamp"]
    assert got["order_id_not_unique"] == gt["anomalous"]["duplicate_order_id"]


def test_merge_upsert(spark, fixture):
    gt = json.loads((fixture["raw"] / "ground_truth.json").read_text())
    silver_path = str(fixture["wh"] / "silver" / "orders")
    target = str(fixture["base"] / "merge_target")
    (spark.read.format("delta").load(silver_path)
     .write.format("delta").mode("overwrite").save(target))
    before = spark.read.format("delta").load(target).count()

    delta_file = sorted(glob.glob(str(fixture["raw"] / "orders_delta" / "*.csv")))[0]
    delta = clean_delta_feed(spark, delta_file)
    metrics = apply_delta_merge(spark, target, delta)

    merged = spark.read.format("delta").load(target)
    assert merged.count() == before + gt["delta"]["inserts"]
    dupes = (merged.groupBy("order_id").count()
             .filter(F.col("count") > 1).count())
    assert dupes == 0
    assert metrics.get("numTargetRowsInserted") == gt["delta"]["inserts"]
    assert metrics.get("numTargetRowsUpdated") == gt["delta"]["updates"]

    # updated rows carry the delta feed's new values
    delta_by_id = {r["order_id"]: r for r in delta.collect()}
    sample_id = gt["delta"]["update_order_ids"][0]
    row = merged.filter(F.col("order_id") == sample_id).collect()[0]
    assert row["status"] == delta_by_id[sample_id]["status"]
    assert row["total_amount"] == delta_by_id[sample_id]["total_amount"]


def test_dq_catches_unparseable_ts_and_null_amount(spark, tmp_path):
    """Regression (round-1 review): DQX range checks pass on NULL input,
    so without explicit not-null rules an unparseable timestamp or a
    missing amount would silently land in Silver."""
    from lakehouse.dq import apply_rules
    from lakehouse.pipeline import ORDERS_SCHEMA, _read_csv
    csv_path = tmp_path / "edge.csv"
    csv_path.write_text(
        "order_id,customer_id,order_ts,status,total_amount,source_row_no\n"
        "1,10,2024-03-01 10:00:00,PAID,50.0,1\n"
        "2,10,not-a-date,PAID,60.0,2\n"
        "3,10,2024-03-01 11:00:00,PAID,,3\n")
    raw = _read_csv(spark, str(csv_path), ORDERS_SCHEMA)
    typed = raw.withColumn("order_ts", F.to_timestamp("order_ts"))
    valid, bad = apply_rules(typed)
    assert valid.count() == 1
    assert bad.count() == 2
    rules = {r for row in bad.collect() for r in row["dq_failures"]}
    assert "order_ts_not_null" in rules
    assert "amount_not_null" in rules


def test_gold_obt_reconciles_with_silver(spark, counts, fixture):
    silver = spark.read.format("delta").load(str(fixture["wh"] / "silver" / "orders"))
    items = spark.read.format("delta").load(str(fixture["wh"] / "bronze" / "order_items"))
    expected = items.join(silver.select("order_id"), "order_id").count()
    assert counts["gold_obt"] == expected
    obt = spark.read.format("delta").load(str(fixture["wh"] / "gold" / "obt"))
    # every OBT row's order exists in Silver, and line_total is consistent
    bad = obt.filter(F.abs(F.col("line_total")
                           - F.round(F.col("quantity") * F.col("unit_price"), 2)) > 0.001)
    assert bad.count() == 0
