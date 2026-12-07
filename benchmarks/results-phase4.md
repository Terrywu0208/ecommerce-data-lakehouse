# Phase 4 — production-hardening review: findings, fixes, measurements

A fourth review round with a different lens: not "does it work" but
"what would a senior data-engineering interviewer flag as *industry
wouldn't do it this way*". Three reviewers (interviewer red-flag
hunter, production architect, resume-risk) went over the repo; the
substantive findings were fixed in code with regression tests, the
rest are documented as known limits. Raw outputs:
[`phase4/gold_refresh.json`](phase4/gold_refresh.json),
[`phase4/real_retail.json`](phase4/real_retail.json).

## Fixed, with tests (`tests/test_phase4_hardening.py`)

1. **Late-arriving dimensions silently dropped orders from Gold.**
   `build_gold` used inner joins; an order whose customer/product row
   had not landed vanished with no trace. Now: LEFT joins, unresolvable
   lines go to a Gold **orphans** table with a reason, reconciliation
   accounts for them, and a refresh binds the order when the dimension
   arrives. (Also fixed en route: Gold never used the SCD2 dimension —
   it still reads the current Bronze dimension snapshot; the SCD2
   table remains a standalone, separately tested artifact. Point-in-time
   Gold joins are a documented limit, ADR 0007.)
2. **Gold was fully rebuilt on every run** — including after each
   24-order Airflow batch. Added two refresh paths and measured all
   three strategies (below): per-order delete+append
   (`build_gold_incremental`) and partition overwrite via
   `replaceWhere` (`build_gold_partition_refresh`). The Airflow job
   ships the partition path. Both are checksum-identical to a full
   rebuild (tests) — and both are *slower* than the rebuild at this
   scale, which is recorded, not hidden.
3. **PII in the BI table.** Gold published `customer_name` in
   plaintext. Removed; Gold now carries a pseudonymous
   `customer_key` (SHA-256) and keeps `customer_id` only as the
   internal join/reconciliation key (ADR 0007).
4. **No time-travel story.** Delta history was used only to read
   MERGE metrics. Added `lakehouse.rollback`
   (`restoreToVersion` runbook) and a test that lands a corrupt batch
   through the normal ingest path (it passes DQ — corruption is not
   always a DQ failure), restores the pre-batch version, and verifies
   the checksum is byte-identical to before.
5. **No data contract at Bronze.** Customers/products were read with
   `inferSchema`. All four landing tables now have explicit contract
   schemas, validated against the actual landing **headers** (a
   renamed producer column raises `ContractError` at ingest). First
   version of the check validated the post-read schema — which Spark
   applies positionally, so it could never fail; its own negative test
   caught that.
6. **Reconciliation was totals-only.** Now also per-`order_date`
   counts and a `max(order_ts)` freshness check, with orphan
   accounting: Silver-with-items == Gold + Orphans in total, per day,
   and at the freshness edge.
7. **No retention policy; the one VACUUM used 0-hour retention.**
   Session defaults now set `deletedFileRetentionDuration` = 7 days
   and `logRetentionDuration` = 30 days for new tables (ADR 0006);
   `vacuum(0)` is labelled throwaway-only in code.
8. **No Delta-vs-Iceberg record.** ADR 0005 (Delta for MERGE/CDC
   ergonomics + the Databricks-shaped stack; Iceberg wins on
   multi-engine and partition evolution; explicit re-evaluation
   triggers).
9. **Airflow DAGs had no retries/timeouts.** Added `retries=2`,
   `retry_delay`, and `execution_timeout` to both DAGs (the job is
   idempotent by design, so retries are safe).

## Real data, finally: UCI Online Retail through the unchanged pipeline

541,909 real transaction lines (Dec 2010 – Dec 2011, CC BY 4.0),
converted by `lakehouse.ingest_real_retail` into the landing layout
and run through the same Bronze → Silver → Gold + reconciliation:

| | |
|---|---|
| Invoices | 25,900 (3,836 cancellations, 3 adjustments) |
| Silver orders | 18,536 |
| Quarantined | **7,364 (28.4% of invoices)** |
| — `amount_not_negative` | 3,838 (real cancellations/returns have negative totals) |
| — `customer_id_not_null` | 3,710 (135,080 source lines, 24.9%, carry no CustomerID) |
| Gold rows | 397,924 |
| Reconciliation | **passes**, including the new per-day + freshness checks |

What the rules did to data they were not designed around — the point
of the exercise:

- The synthetic suite quarantines exactly the anomalies it injects
  (4,000/4,000). On real data the same rules quarantine 28.4% of
  invoices, dominated by two *legitimate* business patterns the
  synthetic design treated as fraud-shaped: guest-checkout invoices
  with no customer id, and cancellations/returns with negative
  totals. Production would route returns to their own flow instead
  of quarantine — recorded as the top known limit below.
- The original DQ timestamp window (2023–2026, fitted to the
  generator's era) would have quarantined **100%** of this feed.
  The window is now an era-agnostic contract parameter
  (2000–2030 sanity bounds) in `dq.py`.
- First contact also crashed the converter on `A`-prefixed
  adjustment invoices (bad-debt rows) — a prefix the synthetic data
  never had. Handled as its own status, not dropped.

## Gold refresh: three strategies, measured

Dataset: the Phase 1 scale fixture (197,000 Silver orders, 393,448
Gold rows, 5 days); refresh set = one full day (39,400 orders — a
20% delta, much larger than a production daily increment). Warmup
discarded, median of 3, checksum gate after every run
(`phase4_bench.py`, raw: `phase4/gold_refresh.json`).

| Path | Runs (s) | Median (s) |
|---|---|---|
| Full rebuild (overwrite) | 19.07 / 19.83 / 19.05 | **19.07** |
| Partition refresh (`replaceWhere` on the day) | 32.85 / 34.65 / 34.38 | **34.38** |
| Per-order incremental (delete+append per order) | 85.72 / 83.60 / 83.91 | **83.91** |

Honest reading — this round's second negative result, and the more
useful one:

- **Per-order incremental is 4.4× slower than rebuilding everything.**
  Delta deletes rewrite every file they touch; 39,400 per-order
  deletes plus the small-job overhead swamp the saved write volume.
  It survives in the codebase only as the correct tool for small,
  scattered correction sets, with the measurement in its docstring.
- **Partition refresh is 2.4× faster than per-order but still 1.8×
  slower than the full rebuild at this scale.** A 393k-row Gold on
  2 cores is small enough that one optimized write pass beats any
  read-modify-write path. The strategy choice is a function of
  table size × delta fraction: production Gold tables are orders of
  magnitude larger and daily deltas are ~1%, not 20% — the regime
  where partition refresh wins is the normal one, but it is NOT the
  regime measured here, and this repo does not claim otherwise.
- The Airflow job ships the partition-refresh path (right shape for
  day-grain batches, idempotent, checksum-gated in tests), with this
  table as the recorded caveat.

## Documented, deliberately not fixed

- **Returns/cancellations deserve their own flow** (see above);
  today they quarantine by design and are counted, not modelled.
- **Gold does not point-in-time join the SCD2 dimension**; it reads
  the current dimension snapshot, so historical orders show current
  customer attributes (country). The SCD2 table itself is fully
  tested; wiring point-in-time joins into Gold is future work.
- **Z-ordering remains a measured alternative layout**, not the
  shipped Gold default (the shipped default is date partitioning) —
  the Phase 3 numbers are layout-specific and are now worded that
  way in BENCHMARKS.md.
- **Single-writer assumption** for MERGE paths (no optimistic-
  concurrency retry), filename-keyed Airflow batch tracking, and
  SCD2 date granularity — all already stated in code docstrings.
- **MinIO remains a smoke test** (200-row S3A roundtrip); headline
  benchmarks run on local filesystem with the same layout.
