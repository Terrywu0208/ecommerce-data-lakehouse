# E-commerce Data Lakehouse — Spark + Delta Lake, CDC, and Profile-First Performance

An e-commerce lakehouse built around what production data does to you:
CDC feeds with deletes, deliveries that arrive late *and* twice, schemas
that drift, and upserts that quietly rewrite the whole table. Everything
runs locally on open-source components — Apache Spark + Delta Lake,
MinIO, Apache Airflow, Databricks' open-source DQX check library — at
2,010,000 orders / 3,939,805 Gold rows, with every claim below measured
and linked to its evidence.

**Headline results** (full table: [BENCHMARKS.md](BENCHMARKS.md)):

- **CDC + reconciliation:** a CDC feed of 2,000 updates / 1,000 inserts
  / 500 deletes applied by Delta MERGE with metrics matching ground
  truth exactly; customers kept as SCD Type 2; a reconciliation job
  across source → Bronze → Silver → Gold that *raises* when a daily
  batch is deliberately dropped.
- **Profile-first performance:** the Spark event log (353 MB shuffle
  on the pipeline path, 0 spill) chose the targets. Date partitioning
  cut a date-range BI scan 38.9 MB → 5.8 MB (6.7×); Z-ordering with a
  capped OPTIMIZE file size cut a per-customer scan 29.8 MB → 3.5 MB
  (8.5×); at 10× scale (39.4M rows) both hold and begin converting to
  wall time (1.5× / 1.3×). Partitioning Silver cut MERGE rows copied
  984,000 → 89,400 (11×); adding the partition predicate cut MERGE
  target scan time a further 39% (median of 5 interleaved rounds).
- **Tried and rejected, on the record:** broadcast hints, AQE and
  shuffle-partition tuning all measured flat against the profile and
  were *not shipped* ([ADR 0004](docs/adr/0004-rejected-tunings.md)).
  An unpartitioned MERGE *loses* to a full overwrite (12.69 s vs
  8.47 s) — that negative result is what motivated the partitioning
  work. No end-to-end wall-clock win is claimed on this 2-core
  sandbox.
- **Phase 4 — hardened against production-shaped criticism**
  ([results](benchmarks/results-phase4.md)): the same unchanged
  pipeline now also runs a **real dataset** (UCI Online Retail,
  541,909 lines — the DQ rules quarantine 28.4% of its invoices, for
  reasons that are themselves the finding); Gold gained a measured
  three-way refresh-strategy comparison (partition `replaceWhere`
  ships; per-order incremental measured 4.4× slower than rebuilding
  and was rejected as the default), keeps late-arriving-dimension
  orders in an **orphans** table instead of silently dropping them,
  carries **no direct identifiers** (pseudonymous `customer_key`), and
  a bad batch can be **rolled back** with Delta time travel
  (`lakehouse.rollback`, regression-tested).

Skills actually demonstrated: Spark performance profiling (event log,
shuffle/spill/task distribution), Delta Lake MERGE and file-rewrite
mechanics, partitioning vs Z-ordering and file skipping, CDC + SCD
Type 2, idempotent backfill design, data-quality quarantine with
ground-truth verification, cross-layer reconciliation, Airflow
asset-aware scheduling.

## Architecture

```mermaid
flowchart LR
    subgraph Landing["Landing (local fs; MinIO s3a:// smoke-tested, scenario 7)"]
        CSV["orders / order_items / customers / products<br/>one CSV per day + CDC feeds"]
    end
    CSV -->|ingest as-is| BRONZE["BRONZE (Delta)<br/>raw rows + ingest metadata"]
    BRONZE -->|DQX check functions, 7 rules| SILVER["SILVER (Delta)<br/>clean, typed, deduplicated<br/>partitioned by order_date"]
    BRONZE -.->|rule failures| QUAR["QUARANTINE (Delta)<br/>rows tagged with failed rule names"]
    SILVER -->|left joins + denormalization| GOLD["GOLD (Delta)<br/>One Big Table for BI (customer_key, no PII)<br/>partitioned by order_date"]
    SILVER -.->|dimension not landed yet| ORPH["GOLD ORPHANS<br/>late-arriving dimensions<br/>bind on refresh"]
    CDC["CDC feed (I/U/D + event_ts)"] -->|MERGE incl. WHEN MATCHED DELETE| SILVER
    CDC -->|SCD Type 2| DIM["customers dimension<br/>effective / expiry / is_current"]
    REC["Reconciliation job<br/>source vs Bronze vs Silver vs Gold"] -.->|raises on mismatch| SILVER
    AF1["Airflow DAG: ingest_orders<br/>(lands a real batch)"] -->|emits Asset delta://silver/orders| AF2["Airflow DAG: build_gold<br/>runs the real Silver ingest + Gold build"]
    GIT["git repo (DAG source)"] -->|sync_dags.sh — GitSync pattern| AF1
```

Incremental loads and CDC land in Silver with Delta `MERGE` keyed on
`order_id`; re-delivering or late-delivering a day is a content no-op
(idempotency is test-proven). Gold refreshes incrementally per
affected order after the first build (ADR 0007). Design decisions
and their trade-offs are recorded as ADRs in [`docs/adr/`](docs/adr/).

## Quick start

Requires Python 3.12 and a JDK 17 (`JAVA_HOME` set; e.g. a Temurin 17
tarball install — this repo does not depend on any other project's
files).

```bash
make setup     # venv + pinned deps + checksum-verified jars/MinIO (scripts/fetch_deps.sh)
make smoke     # Phase 1 pipeline end-to-end on generated data
make test      # full suite: 30 passed, 1 skipped (S3A test needs MinIO up), ~13 min
```

Phase 2/3 benchmark runners and the Airflow stack have their own
entry points — see [BENCHMARKS.md](BENCHMARKS.md),
[`benchmarks/results-phase2.md`](benchmarks/results-phase2.md) and
[`airflow/PHASE2.md`](airflow/PHASE2.md). MinIO (for the S3A test):
`MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin infra/minio/minio server data/minio-data --address :9000 &`

## What the phases were

- **Phase 1** — Medallion data layer; the first MERGE benchmark and its
  negative result ([`benchmarks/results.md`](benchmarks/results.md)).
- **Phase 2** — the nine industry problems: partitioned MERGE, CDC +
  SCD2 + reconciliation, idempotent backfill, schema evolution, skew,
  small files, MinIO S3A, Airflow Assets, DAG hot-reload
  ([`benchmarks/results-phase2.md`](benchmarks/results-phase2.md)).
- **Phase 3** — profile-first performance sprint, plus a 10×
  scale-crossover test added after external review
  ([`benchmarks/results-phase3.md`](benchmarks/results-phase3.md)).
- **Phase 4** — production-hardening round: Bronze data contract,
  Gold orphans/PII/incremental refresh, time-travel rollback,
  per-day + freshness reconciliation, retention policy, and a real
  public dataset (UCI Online Retail) through the unchanged pipeline
  ([`benchmarks/results-phase4.md`](benchmarks/results-phase4.md),
  ADRs [0005](docs/adr/0005-table-format-delta-vs-iceberg.md)–[0007](docs/adr/0007-gold-serving-contract.md)).

## Local substitutes (honest mapping)

| Original description | This reproduction |
|---|---|
| Databricks | Apache Spark 3.5.3 (local mode) + Delta Lake 3.2.0 |
| AWS S3 | MinIO via Spark's S3A connector — Delta roundtrip measured on a 200-row smoke test; the large benchmarks run on local fs with the same layout |
| Databricks DQX | Real `databricks-labs-dqx` 0.17.2 **check functions** drive the rules in `src/lakehouse/dq.py`; the `DQEngine` split workflow needs a Databricks workspace, so the split is this repo's `dq.apply_rules()` using those same functions |
| Airflow on Kubernetes, KubernetesExecutor | Airflow 3.4.0 locally (LocalExecutor, sqlite) — same DAGs, asset scheduling and GitSync delivery proven live. The production shape (KubernetesExecutor + git-sync sidecar) is validated YAML under [`deploy/k8s/`](deploy/k8s/), **not executed** here |
| AWS ECR | Not applicable locally; DAG delivery is git-based, which is also what the K8s git-sync sidecar consumes |

## Data quality

Seven rules declared as data in `src/lakehouse/dq.py` (DQX check
functions): `order_id_not_null`, `customer_id_not_null`, `order_ts_not_null`,
`amount_not_null`, `amount_not_negative`, `order_ts_in_range`, and
uniqueness on `order_id` (first occurrence wins). Upstream of the
rules, all four landing tables carry an explicit data contract
(`pipeline.validate_contract`): a producer that renames or drops a
contracted column fails the ingest at the Bronze boundary. The
timestamp window is an era-agnostic contract parameter (2000–2030
sanity bounds) — it was originally fitted to the synthetic
generator's era and would have quarantined 100% of the real
2010–2011 retail feed (Phase 4). Failures go to the
quarantine Delta table with a `dq_failures` column naming every failed
rule. The generator injects anomalies at known rates and records ground
truth, so quarantine counts are verified exactly by the tests
(Phase 1: 4,000/4,000, per rule). Both the batch pipeline and the
incremental ingest path quarantine-and-proceed with the same split.

## Performance (Phase 3, summary)

Profile → hypothesis → intervention → measurement → decision, with a
correctness gate (row count + amount checksum, checked against
independently computed ground truth) after every variant. The two
shipped defaults are Gold partitioned by `order_date`
([ADR 0001](docs/adr/0001-gold-layout-partition-and-zorder-file-size.md))
and the MERGE partition predicate
([ADR 0002](docs/adr/0002-merge-partition-predicate-and-partition-moves.md)).
The representative BI queries are in [`queries/`](queries/). Full
method and numbers: [`benchmarks/results-phase3.md`](benchmarks/results-phase3.md).

## Environment notes

This repo was developed in a sandbox with three quirks worth knowing
if your numbers differ: Spark is pinned to the IPv6 loopback (the
sandbox overlay corrupts JVM TCP on IPv4), proxy env vars are stripped
before JVM/Airflow processes start (AWS SDK v1 would route loopback
S3A traffic to an egress proxy), and Spark local dirs live under the
repo because `/tmp` is a 512 MB tmpfs. Details are in the code
comments in `src/lakehouse/spark_session.py`.

## Layout

```
src/lakehouse/
  generate_data.py / gen_phase2.py   seeded generators (anomaly + CDC feeds, ground truth)
  spark_session.py   local Spark + Delta session factory (incl. S3A option)
  dq.py              data-quality rules (DQX check functions) + split logic
  pipeline.py        Bronze / Silver / Gold pipeline + MERGE upsert
  cdc.py             CDC apply (MERGE + DELETE), SCD Type 2 customers (idempotent)
  reconcile.py       source/Bronze/Silver/Gold reconciliation (raises on mismatch)
  backfill.py        per-day idempotent MERGE ingest (late/duplicate safe, quarantines)
  rollback.py        Delta time-travel rollback (restoreToVersion runbook)
  ingest_real_retail.py  UCI Online Retail (real data) -> landing layout + full run
  phase4_bench.py    Gold full-rebuild vs incremental-refresh measurement
  airflow_job.py     the Spark job the Airflow consumer DAG runs
  benchmark_merge.py Phase 1 MERGE vs overwrite benchmark
  phase2_bench.py    Phase 2 scenario benchmarks
  phase3_bench.py    Phase 3 profile-first benchmark runner
  merge_ab2.py       MERGE A/B re-run with corrected methodology (warm, interleaved, n=5)
  crossover_bench.py 10x scale-crossover test for the BI byte wins
  eventlog.py        Spark event-log parser used by the profiling benches
airflow/             DAGs (dags-src), GitSync scripts, live evidence, PHASE2.md
deploy/k8s/          KubernetesExecutor + gitSync artifacts (validated, NOT executed)
queries/             the three BI queries the layout work targets (Q1-Q3)
docs/adr/            architecture decision records (layout, MERGE, Assets, rejected tunings)
scripts/             fetch_deps.sh — pinned, checksum-verified jar/MinIO downloads
tests/               31 tests (30 passed, 1 skipped without MinIO), ~13 min
benchmarks/          results*.md per phase + phase3/baseline-profile.md
BENCHMARKS.md        one-page summary of every measured claim
data/, infra/        generated data and fetched binaries (gitignored)
```
