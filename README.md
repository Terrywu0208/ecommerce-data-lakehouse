# E-commerce Data Lakehouse & Orchestration Platform — Local Reproduction

A local, CPU-only, $0 reproduction of the resume project *"E-commerce Data
Lakehouse & Orchestration Platform"*, rebuilt **entirely on open-source
components that run on one machine** — Apache Spark + Delta Lake, MinIO
(S3-compatible object storage), Apache Airflow, and Databricks' open-source
DQX check library. The point is not the stack list: each piece exists to
reproduce a problem production data platforms actually hit (write-amplifying
upserts, CDC with deletes, late/duplicate deliveries, schema drift, hot-key
skew, the small-files problem, cron-vs-data-aware scheduling, DAG delivery
without image rebuilds) and to **measure** what the fix does. Where a
measurement contradicts the "expected" story, the write-ups say so.

> Phase 1: Medallion data layer + first MERGE benchmark
> ([`benchmarks/results.md`](benchmarks/results.md)).
> Phase 2: open-source stack replacement + the nine industry problems in
> [`benchmarks/results-phase2.md`](benchmarks/results-phase2.md), detail in
> [`benchmarks/results-phase2-spark.md`](benchmarks/results-phase2-spark.md)
> and [`airflow/PHASE2.md`](airflow/PHASE2.md).

## Architecture

```mermaid
flowchart LR
    subgraph Landing["Landing (MinIO bucket s3://lakehouse, or local fs laid out the same)"]
        CSV["orders / order_items / customers / products<br/>one CSV per day + CDC feeds"]
    end
    CSV -->|ingest as-is| BRONZE["BRONZE (Delta)<br/>raw rows + ingest metadata"]
    BRONZE -->|DQX-style rules| SILVER["SILVER (Delta)<br/>clean, typed, deduplicated<br/>partitioned by order_date"]
    BRONZE -.->|rule failures| QUAR["QUARANTINE (Delta)<br/>rows tagged with failed rule names"]
    SILVER -->|joins + denormalization| GOLD["GOLD (Delta)<br/>One Big Table for BI"]
    CDC["CDC feed (I/U/D + event_ts)"] -->|MERGE incl. WHEN MATCHED DELETE| SILVER
    CDC -->|SCD Type 2| DIM["customers dimension<br/>effective / expiry / is_current"]
    REC["Reconciliation job<br/>source vs Bronze vs Silver vs Gold"] -.->|fails loudly on mismatch| SILVER
    AF1["Airflow DAG: ingest_orders"] -->|emits Asset delta://silver/orders| AF2["Airflow DAG: build_gold<br/>scheduled on the Asset, not cron"]
    GIT["git repo (DAG source)"] -->|sync_dags.sh — GitSync pattern| AF1
```

Incremental loads and CDC land in Silver with Delta `MERGE` keyed on
`order_id`; re-delivering or late-delivering a day is a content no-op
(idempotency is test-proven, see results). Silver is partitioned by
`order_date`, which cut MERGE write amplification 11.0× at 1M rows
(984,000 → 89,400 rows copied) — though, honestly measured, not wall time
on this 2-core sandbox; the results file explains when each matters.

## Local substitutes (honest mapping)

| Original (resume) | This reproduction |
|---|---|
| Databricks | Apache Spark 3.5.3 (local mode) + Delta Lake 3.2.0 (`delta-spark`) |
| AWS S3 | **MinIO** (RELEASE.2025-04-22) via Spark's S3A connector — Delta tables roundtrip on `s3a://lakehouse/...` (measured); local-fs paths mirror the same layout for the big benchmarks |
| Databricks DQX | Real `databricks-labs-dqx` 0.17.2 check functions drive the rules in `src/lakehouse/dq.py`; the `DQEngine` split workflow needs a Databricks `WorkspaceClient`, so the split is this repo's `dq.apply_rules()` using those same functions. No workspace features claimed |
| Airflow on Kubernetes, KubernetesExecutor | Airflow 3.4.0 running locally with **LocalExecutor** — same DAGs, asset scheduling and GitSync delivery proven live. Production shape (KubernetesExecutor + git-sync sidecar + ECR-style image) is captured as validated YAML under [`deploy/k8s/`](deploy/k8s/) and was **not executed** here |
| AWS ECR | Not applicable locally; DAG delivery is git-based (bare repo + `airflow/sync_dags.sh`), which is also what the K8s git-sync sidecar does |
| Rigid cron scheduling | Airflow **Assets**: the consumer DAG runs when the producer emits the asset, not on a clock — proven with `asset_triggered` run ids in `airflow/evidence/` |

## Data quality

Rules are declared as data (named checks) in `src/lakehouse/dq.py`:
`customer_id_not_null`, `amount_not_negative`, `order_ts_in_range`,
`order_id_unique` (first occurrence wins). Failures go to the quarantine
Delta table with a `dq_failures` column. The generator injects anomalies at
known rates and records ground truth (`data/raw/ground_truth.json`), so
quarantine counts are verified exactly by the tests (Phase 1: 4,000/4,000).

## Performance (Phase 3)

Profile-first sprint at 2,010,000 orders / 3,999,890 items / 3,939,805
Gold rows. The baseline event-log profile (540 MB shuffle, 0 spill,
hottest stage task max/median 1.21 — no straggler) chose the targets;
full method and numbers in
[`benchmarks/results-phase3.md`](benchmarks/results-phase3.md):

- **Bytes scanned** on Gold: date-range revenue query 38.9 MB →
  **5.8 MB (6.7×)** via `order_date` partitioning (now the
  `build_gold` default); per-customer lookup 29.8 MB → **3.5 MB
  (8.5×)** via ZORDER(customer_id) with OPTIMIZE capped at 16 MB
  files (the default OPTIMIZE collapsed the table to one file and
  skipped nothing — measured, in the write-up).
- **MERGE scan time halved** (Delta scanTimeMs 11,330 → 5,313) on the
  1.97M-row partitioned Silver by adding the partition predicate to
  the merge condition (`apply_delta_merge(..., partition_col=...)`);
  rows copied unchanged, ZORDER on the merge key measured flat.
- **Measured flat, not shipped:** broadcast hints (dims already
  auto-broadcast — shuffle identical at 189.0 MB), AQE on/off, and
  shuffle-partition tuning of the Gold build; no end-to-end wall-clock
  claim is made (2-core sandbox, query wall times are startup-bound —
  bytes scanned is the portable metric).

## Quick start

```bash
export JAVA_HOME=~/workspace/llmops-repro/infra/jre   # Temurin 17, reused
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
export PYTHONPATH=src

# --- data layer (Phase 1) ---
.venv/bin/python -m lakehouse.generate_data     # synthetic data + ground truth
.venv/bin/python -m lakehouse.pipeline          # Bronze -> Silver -> Gold
.venv/bin/python -m lakehouse.benchmark_merge   # MERGE vs full overwrite

# --- Phase 2 scenarios + benchmarks ---
.venv/bin/python -m lakehouse.phase2_bench      # scenarios 1, 2, 5, 6, 7

# --- MinIO (needed for the S3A test + scenario 7; stop with pkill -f minio) ---
MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin \
  infra/minio/minio server data/minio-data --address :9000 --console-address :9001 &

# --- tests: full suite, ~11 min (S3A test skips if MinIO is down) ---
.venv/bin/python -m pytest tests/ -v

# --- Airflow (Phase 2 orchestration; see airflow/PHASE2.md) ---
bash airflow/sync_dags.sh        # sync DAGs from the bare git repo
bash airflow/start_airflow.sh    # standalone stack; Ctrl-C stops it
```

### Fetching the jars and MinIO (first time only)

The JVM cannot reach Maven Central from this sandbox, so jars are fetched
with curl into `infra/jars/` and passed via `spark.jars` (all jars and the
MinIO binary are gitignored for size):

```bash
cd infra/jars
curl -O https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar
curl -O https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar
curl -O https://repo1.maven.org/maven2/io/delta/delta-kernel-api/3.2.0/delta-kernel-api-3.2.0.jar
curl -O https://repo1.maven.org/maven2/io/delta/delta-kernel-defaults/3.2.0/delta-kernel-defaults-3.2.0.jar
curl -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
curl -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
cd ../..
# dl.min.io no longer serves binaries (returns a "410 Gone" stub);
# use the GitHub release assets instead:
curl -L -o infra/minio/minio https://github.com/minio/minio/releases/download/RELEASE.2025-04-22T22-12-26Z/minio.linux-amd64.RELEASE.2025-04-22T22-12-26Z
chmod +x infra/minio/minio
```

### Sandbox adaptations (all documented in code)

- Spark is pinned to the IPv6 loopback (`[::1]`): this sandbox's overlay
  corrupts JVM TCP streams on the IPv4 perspective address ("Too large
  frame" / connection resets). MinIO binds all interfaces but Spark talks
  to it over `[::1]`.
- Proxy env vars are stripped before the JVM/Airflow processes start:
  AWS SDK v1 and Airflow's Task SDK honor `http_proxy`, and their
  `NO_PROXY` matching misses the bracketed `[::1]` host, which sent
  loopback traffic to the egress proxy.
- Spark local dirs live under the repo (`.tmp/`), not the 512 MB `/tmp`
  tmpfs. Heavy jobs run sequentially — never Spark and the Airflow
  scheduler at full tilt at the same time on this box.

## Layout

```
src/lakehouse/
  generate_data.py   seeded generator with anomaly injection + ground truth
  gen_phase2.py      1M-row generation + CDC feed generation
  spark_session.py   local Spark + Delta session factory (incl. S3A option)
  dq.py              data-quality rules (DQX check functions) + split logic
  pipeline.py        Bronze / Silver / Gold pipeline + MERGE upsert
  benchmark_merge.py Phase 1 MERGE vs overwrite benchmark
  cdc.py             CDC apply (MERGE + DELETE), SCD Type 2 customers
  reconcile.py       source/Bronze/Silver/Gold reconciliation (fails loudly)
  backfill.py        per-day idempotent MERGE ingest (late/duplicate safe)
  phase2_bench.py    Phase 2 scenario benchmarks (1, 2, 5, 6, 7)
airflow/
  dags-src/          DAG source (producer/consumer, shared asset module)
  sync_dags.sh       GitSync pattern: bare repo -> dags-live/
  start_airflow.sh   local standalone stack launcher
  evidence/          raw CLI/DB outputs proving asset scheduling + hot-reload
  PHASE2.md          orchestration write-up + restart guide
deploy/k8s/          KubernetesExecutor + gitSync Helm values, pod template
                     (deploy artifacts — validated YAML, NOT executed)
tests/               Phase 1 (4) + Phase 2 (11) tests — 15 passed, ~640 s
benchmarks/
  results.md             Phase 1 numbers
  results-phase2.md      Phase 2 combined summary table
  results-phase2-spark.md  Phase 2 data-layer detail + evidence pointers
data/                generated data, Delta tables, MinIO data (gitignored)
infra/jars/          Delta jars (committed); S3A jars (fetched, gitignored)
infra/minio/         MinIO binary (fetched, gitignored)
```
