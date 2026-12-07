# Benchmark results — Phase 2 (combined summary)

Phase 2 replaced every proprietary/cloud component of the original resume
description with an open-source, locally runnable equivalent and re-aimed
the project at problems production data platforms actually hit. Every
number below comes from an actual run in this sandbox; detail,
methodology and per-scenario evidence live in
[`results-phase2-spark.md`](results-phase2-spark.md) (data layer) and
[`../airflow/PHASE2.md`](../airflow/PHASE2.md) (orchestration).

Environment: Spark 3.5.3 `local[2]`, Delta Lake 3.2.0, Airflow 3.4.0,
MinIO RELEASE.2025-04-22, Temurin 17, sandbox VM (~1.5 CPU effective
quota, ~6.4 GB RAM cgroup). Absolute wall times are same-machine ratios
only; structural metrics (Delta operation metrics, partition profiles,
file counts) are the portable figures.

## Industry problem → mechanism → measured result

| # | Problem | Mechanism | Measured result |
|---|---|---|---|
| 1 | Incremental upserts rewrite the whole table | Silver partitioned by `order_date`; Delta MERGE with a feed touching one partition (1M-row table, 20k feed) | Rows copied **984,000 → 89,400 (11.0× less)**, bytes written 22.40 MB → 2.34 MB, only the touched partition's files replaced (1 added / 2 removed). Wall time did **not** improve (17.91 s vs 17.12 s overwrite): at 1M rows on 2 cores the MERGE scan+join dominates. Phase 1 baseline (197k, unpartitioned): 187k/197k rows copied |
| 2 | Change data capture incl. deletes; dimension history; silent data loss | MERGE with `WHEN MATCHED DELETE` (orders CDC), SCD Type 2 (customers), source→Bronze→Silver→Gold reconciliation job | CDC of 2,000 U + 1,000 I + 500 D applied in 10.22 s, Delta metrics match ground truth exactly; 200 customer changes → 5,200 versions, old versions preserved expired; reconciliation passes on the real warehouse and **raises** when a day's file is deliberately dropped |
| 3 | Late / duplicate deliveries corrupt aggregates | Per-day MERGE upsert ingest keyed on `order_id` | Test-proven: day re-delivered + a day delivered late produce Silver/Gold counts and checksums **identical** to the single-run baseline |
| 4 | Source schema changes crash the pipeline | Delta schema evolution (`withSchemaEvolution`) on the MERGE path | Test-proven: new `discount_code` column lands in Silver, old rows null, new rows' populated count matches ground truth |
| 5 | Hot-key skew stalls a shuffle stage | AQE on/off; salting the hot key (two-phase aggregation) | Hot product = 39.97% of 600k items. **Simulated partition profile** (hash-repartition counts, not an event-log stage measurement): imbalance max/median **5.92× → 1.45×** with salting, but wall time got worse (5.37 s vs 3.70 s AQE-off) — job is not straggler-bound at this scale; AQE on was fastest (2.46 s, via partition coalescing). **Measured, not adopted** |
| 6 | Micro-batches create the small-files problem | `OPTIMIZE` compaction + `VACUUM` | 50 appends → **54 data files → 6 files** after OPTIMIZE (10.35 s) + VACUUM (85.88 s — the VACUUM time is a sandbox-filesystem artifact, not a Delta property); row count unchanged. Filtered scan did not speed up (2.17 s → 2.41 s): at 10k rows scans are job-startup-bound |
| 7 | Object storage is part of the real architecture | MinIO (S3-compatible) + Spark S3A connector, Delta table on `s3a://` | Write 6.23 s / read-back 11.38 s for a 200-row Delta table; row count and `sum(total_amount)` match the local copy exactly. Root-caused two real traps on the way: dl.min.io now serves a "410 Gone" stub instead of binaries, and AWS SDK v1 honoring proxy env vars (loopback S3A traffic was sent to the egress proxy) |
| 8 | Cron schedules run whether or not data arrived | Airflow **Assets**: producer DAG emits `delta://silver/orders`; consumer DAG scheduled on the asset only | Proven locally: `ingest_orders` run success → asset event id 1 → `build_gold` run `asset_triggered__2026-12-05T19:59:32.805212+00:00_ig87VF6c`, success; repeated end-to-end a second time. (Round-1 review note: in Phase 2 the consumer task only recorded the trigger; it has since been wired to run the real Silver ingest + Gold build job — see airflow/PHASE2.md "Round-1 review fix" and the newer evidence files) |
| 9 | DAG changes need an image rebuild / scheduler restart | GitSync pattern: bare git repo + sync script feeding Airflow's DAG folder | Proven locally: task added + committed + synced at 20:05:10 UTC; new serialized DAG (with the new task) written 20:05:12 UTC; **scheduler PID 1839 before and after**; the reloaded DAG then executed both tasks |

## Test suite

Full suite (Phase 1 + Phase 2): **15 passed in 640.10 s**, with MinIO
running so the S3A roundtrip test executed for real (it skips cleanly
when MinIO is down). (Current suite after Phase 3 and the round-1–3
review regressions: **30 passed, 1 skipped** — see the
README quick start.)

## What is NOT claimed

- No wall-clock speedup claim for MERGE, salting, or compaction — the
  measurements say otherwise at this scale, and the write-ups say why.
- KubernetesExecutor / git-sync sidecar / ECR: captured as validated
  deploy artifacts under `deploy/k8s/`, **not executed** (no cluster in
  this sandbox). The local proofs (LocalExecutor + `sync_dags.sh`) run
  the same DAG code and the same delivery pattern.
- Databricks / AWS S3 / Databricks DQX `DQEngine`: replaced by Spark +
  Delta Lake, MinIO, and DQX check functions respectively (see the
  README mapping table).
