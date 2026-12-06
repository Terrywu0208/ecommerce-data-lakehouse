# Benchmark results — Phase 2 (Spark / Delta side)

All numbers below come from actual runs of `python -m lakehouse.phase2_bench`
in this sandbox; per-scenario JSON evidence is under `data/phase2/`
(`scenario1.json`, `scenario2.json`, `scenario5.json`, `scenario6.json`,
`scenario7.json`). Nothing is estimated. Environment for every run unless
stated otherwise: Spark 3.5.3 `local[2]`, Delta Lake 3.2.0, Temurin 17,
driver memory 1.5–2 g, shuffle partitions 4, sandbox VM (~1.5 CPU effective
quota, ~6.4 GB RAM cgroup). Absolute times are not comparable to a real
cluster; ratios and Delta operation metrics on the same machine are the
meaningful figures. Wall times are medians of 2 runs (both runs shown).

## Scenario 1 — Partitioned MERGE at ~1M rows

**Setup.** Generator extended to 10 days × 100,000 orders/day =
1,002,000 rows written, 994,000 clean Silver rows (8,000 quarantined).
Silver is partitioned by a new `order_date` column (`partitionBy`).
The delta feed is 20,000 rows — 10,000 updates + 10,000 inserts — whose
`order_ts` all fall on a single day (2024-03-06), so a partitioned MERGE
should only rewrite that day's files. An unpartitioned Silver built from
the same Bronze serves as a same-scale control. Phase 1 comparison point:
197,000 rows unpartitioned, MERGE 12.69 s vs overwrite 8.47 s, with
`numTargetRowsCopied` = 187,000 (95% of the table rewritten).

**Results.**

| Table | Strategy | Run times (s) | Median (s) | Rows copied | Files added/removed | Bytes added |
|---|---|---|---|---|---|---|
| Partitioned (994k) | MERGE | 22.80, 13.02 | **17.91** | **89,400** | 1 / 2 | 2.34 MB |
| Partitioned (994k) | Full overwrite | 21.62, 12.61 | **17.12** | — (full rewrite) | — | — |
| Unpartitioned (994k) | MERGE | 15.58, 10.21 | **12.90** | **984,000** | 2 / 2 | 22.40 MB |
| Unpartitioned (994k) | Full overwrite | 12.76, 7.89 | **10.33** | — (full rewrite) | — | — |

Correctness gate passed: MERGE and overwrite results are checksum-identical
(1,004,000 rows, sum(total_amount) = 1,538,693,321.92) for both layouts, and
the partitioned MERGE metrics show exactly 10,000 rows updated + 10,000
inserted.

**Reading the result.** Partitioning delivered the structural win exactly
as theory predicts: rows copied fell 11.0× (984,000 → 89,400 — precisely
the touched partition's 99,400 rows minus the 10,000 updated ones), bytes
written fell 9.6×, and only the touched partition's files were replaced.
But on this throttled single node, wall time did **not** follow: MERGE
still pays a full-table scan + join (`scanTimeMs` 8.8 s of the 11.5 s
execution time), and at ~1M rows that fixed cost, not rewrite volume,
dominates — partitioned MERGE (17.91 s) ≈ partitioned overwrite (17.12 s),
and both are slower in absolute terms than the unpartitioned runs, whose
simpler plans win on 2 cores. Honest conclusion: partitioning is a
*write-amplification* fix whose wall-clock payoff needs either a much
larger table (rewrite volume ≫ scan cost) or a cluster where the scan
parallelizes; at 1M rows on local[2] the metric to quote is rows/bytes
copied, not seconds.

*Bug found and fixed during this scenario:* the first feed generation
derived insert ids from the max id of the touched day's file only; since
order ids are sequential across days, the "inserts" collided with the next
day's real orders (19,945 matched-updates instead of 10,000 + 10,000
inserts, 2 partitions touched). The generator now scans all day files for
the global max id. Numbers above are from the corrected feed.

## Scenario 2 — CDC + SCD Type 2 + reconciliation

**Setup.** CDC feeds generated from the Phase 1 dataset (197,000-row
Silver): orders feed with 2,000 updates + 1,000 inserts + 500 deletes
(each row carries `op` and `event_ts`; latest event per key wins);
customers feed with 200 attribute changes. Reconciliation compares row
counts and `sum(total_amount)` for source → Bronze → Silver + Quarantine →
Gold (Gold de-duplicated to one row per order before summing).

**Measured.**

- Orders CDC MERGE applied in **10.22 s**; Delta metrics match ground
  truth exactly: 2,000 updated, 1,000 inserted, **500 deleted**
  (`WHEN MATCHED DELETE`). Silver went 197,000 → 197,500 rows;
  sum(total_amount) 305,628,609.27 → 303,143,113.71.
- Customers SCD Type 2: 5,000 initial current versions; after the feed,
  5,200 total versions (200 changed customers × 1 expired + 1 new current
  version). The test suite proves a changed customer keeps the old version
  with `is_current = false` and `expiry_date` = day before the new
  version's `effective_date`, and that every customer has exactly one
  current version.
- Reconciliation on the Phase 1 warehouse: all three checks pass
  (source = Bronze = 201,000 rows; Silver + Quarantine = Bronze;
  Gold distinct orders = Silver = 197,000 rows / 305,628,609.27).
  The test suite proves it raises `ReconciliationError` when one day's
  orders file is dropped before ingest (source ≠ Bronze).

## Scenario 3 — Idempotent backfill

**Method.** Day files are ingested one by one with a MERGE upsert on
`order_id` (`lakehouse.backfill.ingest_orders_day`). Test-scale fixture:
3 days × 300 orders. Sequence: day 1, day 2, **day 2 again** (duplicate
delivery), **day 3 late**. Result is compared against a single clean
`run_pipeline` baseline.

**Result (test-proven).** Silver row count + `sum(total_amount)` and Gold
row count + `sum(line_total)` are identical between the backfill run and
the baseline. Re-delivery is a content no-op because the MERGE rewrites
the same values; arrival order does not matter because the key, not the
file order, decides the final state.

## Scenario 4 — Schema evolution

**Method.** Silver is created from a base orders file (Phase 1 schema).
A new file arrives with an extra `discount_code` column (~70% populated)
and is ingested with the same MERGE path plus Delta schema evolution
(`withSchemaEvolution`).

**Result (test-proven).** The pipeline does not crash; Silver gains the
`discount_code` column; all pre-existing rows read back with
`discount_code = null`; the new rows' non-null count matches the CSV
ground truth exactly. Type widening was not applicable: the landing format
is CSV (all values are text until the pipeline casts them), so there is no
narrow typed column in the source to widen — only the additive-column case
is meaningful here, and it is the one demonstrated.

## Scenario 5 — Data skew: AQE off vs on vs salting

**Setup.** 600,000 order items over 500 products, with product 1 as a hot
key at 39.97% of rows (239,846 items, generator-measured). Job:
`groupBy(product_id)` revenue aggregation. Skew proxy (no event log, no
REST API): the input is hash-repartitioned into 8 partitions by the group
key and per-partition row counts are computed with `spark_partition_id()`
— max vs median partition size is the load imbalance a shuffle stage
would face. Wall time is the median of 2 full aggregation runs; all three
configurations return identical results (500 groups, total revenue
452,113,835.58 — asserted).

**Measured.**

| Configuration | Run times (s) | Median (s) |
|---|---|---|
| AQE off | 4.21, 3.20 | **3.70** |
| AQE on | 2.38, 2.53 | **2.46** |
| AQE on + salting (16 salts, two-phase) | 6.42, 4.32 | **5.37** |

| Shuffle profile (8 partitions) | Max rows | Median rows | Max / median |
|---|---|---|---|
| Unsalted (by product_id) | 275,824 | 46,592 | **5.92×** |
| Salted (by product_id, salt) | 107,360 | 74,142 | **1.45×** |

**Reading the result.** Salting works exactly as advertised on the skew
metric — the hottest partition drops from 5.92× the median to 1.45× —
but at this scale it *loses* on wall time: the aggregation output is tiny
(500 groups) and the job is not straggler-bound on 2 local cores, so the
second shuffle of the two-phase aggregation costs more than the imbalance
it removes. AQE on was the fastest configuration (2.46 s vs 3.70 s off),
consistent with AQE coalescing the small shuffle partitions (only 4
configured) rather than with any skew handling — for a plain `groupBy`
AQE has no skew-join optimization to apply. Honest conclusion: at 600k
rows / local[2], measure first — the skew is real in the partition
profile but is not the bottleneck; salting is the right tool when a
straggler task actually dominates a stage, which this job does not have.

## Scenario 6 — Small files + OPTIMIZE / VACUUM

**Setup.** 50 micro-batch appends of 200 orders each (10,000 rows) to one
Delta table. Filtered scan = `status = 'paid' AND total_amount > 500`
count + sum, median of 2 runs. Then `OPTIMIZE` (compaction), then
`VACUUM` with `retentionHours = 0` and the retention-duration check
disabled (demo only — this would be unsafe in production).

**Measured.**

| State | Data files | Filtered scan (median s) |
|---|---|---|
| After 50 appends | **54** | 2.17 |
| After OPTIMIZE + VACUUM | **6** | 2.41 |

OPTIMIZE itself took 10.35 s; VACUUM took 85.88 s (it physically deleted
50 files/directories on this sandbox filesystem). Row count unchanged
(10,000 before and after; the test suite proves OPTIMIZE/VACUUM preserve
contents at small scale too).

**Reading the result.** File count collapsed 54 → 6 as expected (the 4
extra files before compaction are Delta's per-commit overhead files from
the append pattern). Scan time did **not** improve (2.17 s → 2.41 s): at
10,000 rows a scan is dominated by Spark job startup (~2 s), not by file
count — the small-files penalty is a metadata/listing and per-file
overhead effect that only bites at larger file counts and on object
storage. The honest claim here is the file-count reduction and the
mechanics (OPTIMIZE + VACUUM with 0-hour retention), not a scan speedup.

## Scenario 7 — MinIO / S3A smoke test

**Setup.** MinIO server (RELEASE.2025-04-22) running locally with its data
dir under `data/minio-data`, bucket `lakehouse` created via boto3. Spark
session extended with an `s3a` option in `spark_session.py` (hadoop-aws
3.3.4 + aws-java-sdk-bundle 1.12.262 from `infra/jars/`, path-style
access, endpoint `http://[::1]:9000`, demo credentials minioadmin /
minioadmin — local demo only, not real secrets). Workload: a 200-row
orders Delta table written to `s3a://lakehouse/warehouse/smoke_orders`
and read back, compared against a local-filesystem copy.

**Measured.** S3A write **6.23 s**, read-back **11.38 s**; row count 200 =
200 and `sum(total_amount)` 95,691.43 = 95,691.43 — exact match with the
local copy. The pytest test (subprocess-isolated, see below) performs the
same roundtrip and is skipped cleanly when MinIO is not running. MinIO
was stopped after the runs.

**Two environment traps found and fixed (this is the real lesson):**

1. *The parent-provided `infra/minio/minio` was not a binary* — it is a
   405-byte text file containing a "410 Gone" notice (MinIO has archived
   its open-source downloads; dl.min.io no longer serves binaries). A
   real binary (118 MB ELF, RELEASE.2025-04-22T22-12-26Z) was fetched
   from the GitHub release assets instead. (After the runs the real
   binary replaced the stub at `infra/minio/minio`; it is gitignored
   because of its size — see the README for the fetch command.)
2. *S3A hung/reset for ~15 minutes of diagnosis.* Symptom: S3A stuck in
   `getObjectMetadata` retry loops; root exception
   `SdkClientException: Unable to execute HTTP request: Connection reset`
   ("The server failed to respond with a valid HTTP response"). Isolation
   showed: boto3 and even a raw-socket Python SigV4 request succeed on
   both stacks; JVM `HttpURLConnection` succeeds on `[::1]` but fails
   instantly on 127.0.0.1 (the sandbox overlay corrupts JVM IPv4-loopback
   streams); the AWS SDK failed on **both**. Final root cause: this
   sandbox exports `http_proxy`/`https_proxy` env vars for an egress
   proxy, AWS SDK v1 (1.12.262) honors proxy *environment variables*, and
   its `NO_PROXY` matching does not cover the bracketed `[::1]` host — so
   loopback S3A traffic was sent to the egress proxy, which reset it.
   Fix: `get_spark(s3a=True)` strips the proxy env vars before launching
   the driver JVM, and the endpoint uses `[::1]`. After the fix,
   `listBuckets` returns in 0.5 s and the full Delta roundtrip above
   passes. The task brief's guess that "IPv4 loopback is fine for MinIO"
   holds for the Go server and for Python clients, but not for the JVM
   S3A client in this sandbox.

*Test-isolation note:* the S3A pytest runs the roundtrip in a subprocess.
In a shared pytest process, PySpark fixes the JVM classpath at the first
session, so an in-process S3A session created after other modules fails
with `ClassNotFoundException: S3AFileSystem` (observed, then fixed this
way).

## Test suite

Full suite (Phase 1 + Phase 2), MinIO running so the S3A test executes
for real: **15 passed in 640.10 s (10 min 40 s)** (4 Phase 1 tests; 11 Phase 2 tests
covering partitioned MERGE metrics, CDC merge + delete, SCD2 history,
reconciliation pass + dropped-batch detection, idempotent backfill,
schema evolution, skew aggregation consistency across AQE/salting,
OPTIMIZE/VACUUM content preservation, and the MinIO roundtrip).

## Caveats

- Single-node local Spark on a shared, throttled CPU: treat all wall
  times as same-machine ratios only. Several scenarios (1, 5, 6) show the
  sandbox's fixed costs (JVM/session startup, full scans, job scheduling)
  swamping the effect being measured; the structural metrics (Delta
  operation metrics, partition profiles, file counts) are reported
  alongside precisely so the claims do not overreach the wall-clock data.
- VACUUM with `retentionHours = 0` is a demo-only setting; it destroys
  time-travel history and would be unsafe against concurrent readers.
- MinIO credentials are the server's well-known defaults for a throwaway
  local demo, stated here deliberately; nothing real is protected by them.
