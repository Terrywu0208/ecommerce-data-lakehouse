# Benchmark results — incremental upsert: Delta MERGE vs full overwrite

All numbers below come from an actual run of
`python -m lakehouse.benchmark_merge` in this sandbox. Nothing is estimated.

## Setup

| Item | Value |
|---|---|
| Silver orders table (target) | 197,000 rows |
| Delta feed (next-day file) | 20,000 rows (updates + inserts, see ground_truth.json) |
| Final table after applying feed | 207,000 rows |
| Spark | 3.5.3 local[2], driver memory 1500m, shuffle partitions 4 |
| Delta Lake | delta-spark 3.2.0 |
| Java | Temurin 17 (reused from llmops-repro infra) |
| Hardware | Sandbox VM, 4 vCPU shared (1.5 CPU effective quota), ~6.4 GB RAM cgroup limit |
| OS / Python | Linux-7.0.0-44-generic-x86_64-with-glibc2.39 / Python 3.12.3 |
| Repetitions | 2 runs per strategy, median reported — **superseded methodology (round-4 note): n=2 with first-run warm-up contamination in both arms; the Phase-3 MERGE A/B (warm session, 5 interleaved rounds, checksum gates) is the authoritative protocol. The direction of this result (unpartitioned MERGE loses to overwrite at this scale) is corroborated by the Phase-4 Gold refresh bench, but the exact 12.69/8.47 s figures should be read as early, low-n measurements.** |

## Results

| Strategy | Run times (s) | Median (s) |
|---|---|---|
| Delta MERGE upsert (key: order_id) | 18.01, 7.36 | **12.69** |
| Full overwrite (recompute + rewrite whole table) | 11.51, 5.42 | **8.47** |

On this dataset and machine, full overwrite was faster: MERGE took
**1.50x** the median wall time of overwrite (equivalently, MERGE ran at
0.67x the speed). See "Reading the result" below — this is the honest
measured outcome at this scale, not a typo.

MERGE operation metrics reported by Delta Lake for the last run:
`{'numOutputRows': 207000, 'numTargetBytesAdded': 4887091, 'numTargetRowsInserted': 10000, 'numTargetFilesAdded': 3, 'numTargetRowsMatchedDeleted': 0, 'numTargetFilesRemoved': 2, 'numTargetRowsMatchedUpdated': 10000, 'executionTimeMs': 6682, 'numTargetDeletionVectorsUpdated': 0, 'numTargetRowsCopied': 187000, 'rewriteTimeMs': 1759, 'numTargetRowsUpdated': 10000, 'numTargetDeletionVectorsRemoved': 0, 'numTargetRowsDeleted': 0, 'scanTimeMs': 4432, 'numSourceRows': 20000, 'numTargetDeletionVectorsAdded': 0, 'numTargetChangeFilesAdded': 0, 'numTargetRowsNotMatchedBySourceUpdated': 0, 'numTargetRowsNotMatchedBySourceDeleted': 0, 'numTargetBytesRemoved': 4630785}`

## Methodology

- Both strategies start from a fresh copy of the identical Silver table and
  apply the identical, already-cleaned delta feed.
- The overwrite baseline recomputes the full result set (existing rows
  anti-joined against the delta's order_ids, unioned with the delta) and
  rewrites the entire table — the honest equivalent of a nightly full reload.
- Wall time is `time.perf_counter()` around the write/merge action only;
  table-copy setup is excluded.
- Correctness gate: after both runs, row count, distinct order_id count and
  `sum(total_amount)` must be identical between the two results, and the
  MERGE result must contain no duplicate order_ids. The benchmark asserts
  this and fails otherwise.

## Reading the result

Why did MERGE lose here? The Delta operation metrics show
`numTargetRowsCopied: 187000` out of 197,000 target rows: the Silver table
is stored in only 2 data files, and the 10,000 updated order_ids are spread
across both, so MERGE had to rewrite essentially the whole table anyway —
and pay a join/scan on top. Full overwrite skips the join and just rewrites.

MERGE's structural advantage (rewriting only files that contain matched
rows) needs a table partitioned/clustered so updates touch a small fraction
of files, and a table large enough that the avoided rewrite dwarfs the join
cost. At ~200k rows in 2 files on a throttled shared CPU, neither holds.
The resume-relevant claim this benchmark *does* support: the MERGE upsert
is implemented and correctness-verified (10,000 updates + 10,000 inserts
applied, no duplicate order_ids, checksum identical to the overwrite
result). The performance claim should be re-measured at larger scale /
with partitioning before being quoted.

## Caveats

- Single-node local Spark on a shared, throttled sandbox CPU: absolute times
  are not comparable to a Databricks cluster. The MERGE/overwrite ratio on
  the same data and machine is the meaningful figure.
- Run-to-run variance is large (first run of each strategy includes JVM/JIT
  warm-up); medians of 2 runs are reported, and both runs are shown.
