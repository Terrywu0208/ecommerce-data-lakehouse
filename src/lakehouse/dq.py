"""Data-quality rules for the Silver layer, in the style of Databricks DQX.

Rules are declared as data: a list of (name, check column) pairs built from
the real `databricks-labs-dqx` check functions (`check_funcs`). DQX check
functions return NULL when a row passes and an error-message string when it
fails, which is exactly the signal used to split valid rows from quarantined
rows.

Substitution note: the full DQX `DQEngine.apply_checks_and_split` workflow
requires a Databricks `WorkspaceClient`, which does not exist in this local,
workspace-less environment (verified: constructing `DQEngine` with a dummy
client fails on workspace authentication). The split is therefore performed
by `apply_rules()` below, using the same DQX check functions. The uniqueness
rule is implemented with a window function because DQX expresses uniqueness
as a dataset-level check; here it is made row-precise (first occurrence by
`source_row_no` wins, later copies are quarantined).
"""

from __future__ import annotations

from databricks.labs.dqx import check_funcs as cf
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Sanity window for order timestamps — a data-contract parameter, not
# a property of any one feed. Phase-4 lesson, learned the hard way:
# this was "2023-01-01 .. 2026-01-01", fitted to the synthetic
# generator's era, and it quarantined 100% of the real UCI Online
# Retail feed (Dec 2010 – Dec 2011) on first contact. The bounds are
# now era-agnostic sanity limits (no e-commerce orders before 2000,
# none accepted from 2030 on); a production contract would pin the
# window per source system. The generator's injected bad timestamps
# (1998 / 2031) still fall outside, so ground-truth tests are unchanged.
TS_MIN = "2000-01-01 00:00:00"
TS_MAX = "2030-01-01 00:00:00"

UNIQUE_RULE = "order_id_not_unique"


def row_checks() -> list[tuple[str, "F.Column"]]:
    """Declarative row-level rules: (rule name, DQX check column)."""
    return [
        # A NULL order_id would pass the uniqueness window below (all
        # NULLs partition together, first copy kept) and could then
        # never MERGE-match; quarantine it explicitly (round-2 fix).
        ("order_id_not_null", cf.is_not_null("order_id")),
        ("customer_id_not_null", cf.is_not_null("customer_id")),
        # Explicit null guards first: DQX range/comparison checks return
        # NULL (= "pass" in this split) for NULL input, so without these
        # two rules a row with an unparseable timestamp (to_timestamp ->
        # NULL) or a missing amount would silently pass into Silver.
        # (Round-1 review fix; regression-tested in test_pipeline.py.)
        ("order_ts_not_null", cf.is_not_null("order_ts")),
        ("amount_not_null", cf.is_not_null("total_amount")),
        ("amount_not_negative",
         cf.is_not_less_than("total_amount", limit=0)),
        ("order_ts_in_range",
         cf.is_in_range("order_ts", min_limit=TS_MIN, max_limit=TS_MAX)),
    ]


def apply_rules(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split `df` into (valid, quarantine) using the declared rules.

    Quarantined rows carry a `dq_failures` array column naming every rule
    they failed. Uniqueness is applied after the row-level rules, on the
    surviving rows, so a duplicate copy of an already-quarantined row is not
    double-counted.
    """
    checks = row_checks()
    scored = df
    for name, check_col in checks:
        scored = scored.withColumn(f"__err_{name}", check_col)

    err_cols = [f"__err_{name}" for name, _ in checks]
    scored = scored.withColumn(
        "dq_failures_raw",
        F.array(*[F.when(F.col(c).isNotNull(), F.lit(n))
                  for (n, _), c in zip(checks, err_cols)]))
    scored = scored.withColumn(
        "dq_failures",
        F.expr("filter(dq_failures_raw, x -> x is not null)")).drop("dq_failures_raw")

    any_error = None
    for c in err_cols:
        cond = F.col(c).isNotNull()
        any_error = cond if any_error is None else (any_error | cond)

    valid = scored.filter(~any_error).drop(*err_cols)
    bad = scored.filter(any_error).drop(*err_cols)

    # Uniqueness: keep the first occurrence (smallest source_row_no),
    # quarantine later copies.
    w = Window.partitionBy("order_id").orderBy(F.col("source_row_no").asc())
    ranked = valid.withColumn("__rn", F.row_number().over(w))
    deduped = ranked.filter(F.col("__rn") == 1).drop("__rn")
    dupes = (ranked.filter(F.col("__rn") > 1)
             .withColumn("dq_failures", F.array(F.lit(UNIQUE_RULE)))
             .drop("__rn"))

    quarantine = bad.unionByName(dupes)
    silver = deduped.drop("dq_failures")
    return silver, quarantine
