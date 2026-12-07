# Phase 2 — Airflow orchestration (local proof) + K8s deploy artifacts

> **Current state (2026-12-06, after the round-1/round-2 review fixes):**
> the DAGs now run the real pipeline — the producer lands 24-order
> pipeline-schema batches and the consumer runs `lakehouse.airflow_job`
> (Silver ingest + Gold rebuild, crash/retry-safe). The sections below
> describe the Phase 2 proof **as originally run**, when the consumer
> was a marker-file proof-of-pattern; they are kept as the historical
> record of the Asset-scheduling and hot-reload evidence (that evidence
> is about Airflow's scheduling behaviour, which the fix did not
> change). The current-state description is the final section,
> "Round-1 review fix", plus `../src/lakehouse/airflow_job.py`.


Phase 2 adds the orchestration layer that Phase 1 (see `../README.md`)
explicitly left out: Apache Airflow DAGs, **asset-based scheduling**, a
**GitSync-style DAG delivery** flow, and a **DAG hot-reload proof** — all run
locally in this sandbox. The production Kubernetes shape is captured as
deploy artifacts under `../deploy/k8s/` and was **not** executed here.

## What ran locally

| Piece | Detail |
|---|---|
| Airflow version | **3.4.0** (needs >= 3.x for the Assets API used here), Python 3.12 |
| Install | Dedicated venv `../.venv-airflow` (the main `.venv` was not touched), installed with the official constraints file `constraints-3.4.0/constraints-3.12.txt`. Log: `evidence/pip_install.log` |
| Mode | `airflow standalone` (api-server + scheduler + dag-processor + triggerer in one launcher), **LocalExecutor**, sqlite metadata DB at `airflow/airflow.db` |
| Config | `airflow/airflow.cfg` (template: `airflow.cfg.example`); `AIRFLOW_HOME` = this `airflow/` directory; `dags_folder` = `airflow/dags-live/` |
| DAG delivery | `dags-src/` is the editable source → pushed to bare repo `airflow/dags.git` → `sync_dags.sh` clones/pulls it into `airflow/dags-live/`, which is what Airflow reads. This mirrors the production git-sync sidecar (see deploy section) |

### The two DAGs (`dags-src/`) — as originally run (superseded, see banner)

- **`ingest_orders`** (producer, `schedule=None`): a `PythonOperator` running
  `scripts/append_batch.py`, which writes one small CSV batch (3 rows) into
  `airflow/data/landing/` and prints counts. **No Spark.** The task declares
  `outlets=[Asset("delta://silver/orders")]` (asset defined once in
  `shared_assets.py`).
- **`build_gold`** (consumer): scheduled **only** on that asset
  (`schedule=[SILVER_ORDERS_ASSET]`, no timetable). Its task writes a
  timestamped marker file into `airflow/data/gold_triggered/` recording the
  run id that consumed the event.

## Evidence 1 — asset scheduling works

Raw outputs: `evidence/08_asset_scheduling_proof.txt`,
`evidence/09_asset_events_db.txt`, `evidence/14_final_runs.txt`.

- Triggered the producer: `airflow dags trigger ingest_orders`
  → run `manual__2026-12-05T19:59:05.514597+00:00`, **success**
  (19:59:06 → 19:59:34 UTC), landing file
  `data/landing/orders_batch_20261205T195932635185.csv`.
- That success emitted **asset event id 1** for `delta://silver/orders`
  at 2026-12-05 19:59:32.805212 UTC (from `ingest_orders` /
  `manual__2026-12-05T19:59:05.514597+00:00`).
- Airflow created for `build_gold` the run
  **`asset_triggered__2026-12-05T19:59:32.805212+00:00_ig87VF6c`** —
  `dag_run.run_type = 'asset_triggered'` in the metadata DB — **success**
  (19:59:33 → 19:59:37), marker file
  `data/gold_triggered/gold_triggered_20261205T195937228192.txt` contains
  that exact run id.
- The cycle repeated end-to-end a second time at 20:08 (after the hot-reload
  below): `build_gold` run
  `asset_triggered__2026-12-05T20:08:17.903966+00:00_RSjPLxR`, success.

Note: Airflow 3.4's CLI has no `assets list-events` subcommand
(`assets list` / `assets details` / `assets materialize` only), so the event
record above is quoted from the metadata DB (`asset_event` table) in
`evidence/09_asset_events_db.txt`, alongside the CLI outputs.

## Evidence 2 — DAG hot-reload without scheduler restart

Raw outputs: `evidence/10_hotreload_before.txt`,
`evidence/11_sync_after_edit.txt`, `evidence/12_hotreload_after.txt`,
`evidence/13_post_hotreload_run.txt`.

- **Before** (2026-12-05 20:03–20:04 UTC): scheduler PID **1839**.
  `ingest_orders` as parsed: `task_ids = ['ingest_batch']`, description
  `"Land a small orders batch and publish the silver/orders asset event"`.
- **Change**: in `dags-src/ingest_orders.py`, added a new task
  `hot_reload_marker` (downstream of `ingest_batch`) and appended
  `[hot-reload v2]` to the DAG description. Committed to the bare repo
  (`ea2c3e2`, on top of `5c18f2d`) and ran `./sync_dags.sh`
  (20:05:10 UTC; `dags-live` fast-forwarded to `ea2c3e2`).
- **After** (20:05:12 UTC — 2 s after the sync): the dag-processor wrote a
  **new serialized DAG** to the metadata DB:
  `task_ids = ['hot_reload_marker', 'ingest_batch']`, description
  `"... [hot-reload v2]"`. Scheduler PID after: **1839 — unchanged**; no
  Airflow component was restarted.
- The reloaded DAG then actually executed: triggering `ingest_orders` at
  20:08 ran both tasks (`airflow tasks list ingest_orders` shows
  `hot_reload_marker` + `ingest_batch`), produced a second landing batch and
  the second asset-triggered `build_gold` run above.
  (Minor honesty note: the `description` column shown by
  `airflow dags details` lags behind — it reads the `DagModel` row; the
  serialized-DAG rows quoted here are what the scheduler actually runs.)

## Failures encountered on the way (all fixed, none hidden)

The first three `ingest_orders` runs (19:49, 19:51, 19:56 UTC) **failed**;
they are still visible in `evidence/14_final_runs.txt`:

1. **19:49 / 19:51 — "Could not reach the Execution API server … timed out."**
   The sandbox shell exports `HTTP_PROXY`/`HTTPS_PROXY` (egress proxy) and a
   `NO_PROXY` containing bracketed IPv6 entries that break the Task SDK's
   httpx URL handling, so task supervisors could not reach the Execution API
   on `127.0.0.1:8080`. Fix: `start_airflow.sh` strips all proxy variables
   for Airflow processes (they only talk to localhost).
2. **19:56 — `ServerResponseError: Invalid auth token`.** With no
   `api_auth.jwt_secret` configured, the standalone components did not share
   one token-signing secret. Fix: a fixed random `jwt_secret` in the local
   `airflow.cfg` (the committed `airflow.cfg.example` shows a placeholder;
   the real local cfg is gitignored).
3. Separately, the first `airflow standalone` launch failed with
   `FileNotFoundError: 'airflow'` because standalone spawns subcommands by
   name and the venv was not on `PATH`; `start_airflow.sh` prepends
   `.venv-airflow/bin` to `PATH`.

Also: mid-proof, the sandbox service restarted once (~20:00 UTC), killing
the Airflow processes. The stack was relaunched with the same DB, so all run
history above survived; the hot-reload PID proof uses the post-restart
scheduler (PID 1839) consistently for both its before and after readings.

## How to restart everything

```bash
cd ~/workspace/lakehouse-repro

# 1. (first time only) create the venv + install
python3 -m venv .venv-airflow
.venv-airflow/bin/pip install "apache-airflow==3.4.0" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"
#    …and create airflow/airflow.cfg from airflow/airflow.cfg.example,
#    setting [api_auth] jwt_secret to any random value.

# 2. (first time only) build the DAG bare repo from dags-src
cd airflow/dags-src && git init -b main . && git add -A \
  && git commit -m "DAGs" && git remote add origin ../dags.git
git init --bare -b main ../dags.git && git push origin main && cd ../..

# 3. sync DAGs into the live folder Airflow reads
bash airflow/sync_dags.sh

# 4. start the stack (standalone: api-server/scheduler/dag-processor/triggerer)
bash airflow/start_airflow.sh        # foreground; Ctrl-C stops it
#    UI/API on http://127.0.0.1:8080 (admin password printed at startup)

# 5. in another shell, drive it (env mirrors start_airflow.sh)
export AIRFLOW_HOME=$PWD/airflow PATH=$PWD/.venv-airflow/bin:$PATH
unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY all_proxy ALL_PROXY
airflow dags unpause ingest_orders && airflow dags unpause build_gold
airflow dags trigger ingest_orders   # watch build_gold get asset_triggered
airflow dags list-runs build_gold

# hot-reload: edit airflow/dags-src/*.py, commit + push to ../dags.git,
# run bash airflow/sync_dags.sh — the running scheduler picks it up.
```

## Deploy-only artifacts (`../deploy/k8s/`) — NOT executed in this sandbox

These describe the production shape only; no cluster exists here and nothing
was applied:

- `values.yaml` — Helm values for the **official Apache Airflow chart**:
  `executor: KubernetesExecutor`, DAG delivery via the chart's **git-sync
  sidecar** (`dags.gitSync`: repo / branch `main` / `wait: 60` poll
  interval), Airflow image from an **ECR-style placeholder registry**
  (`123456789012.dkr.ecr.us-west-2.amazonaws.com/lakehouse-airflow:3.4.0-phase2`),
  external Postgres metadata DB (secret-referenced), component resources.
- `pod_template.yaml` — the **worker pod template** the KubernetesExecutor
  clones for every task pod (same placeholder image, resource
  requests/limits, non-root, read-only DAGs volume).

The mapping to the local proof is one-to-one: git-sync sidecar ↔
`sync_dags.sh` + `dags.git`; KubernetesExecutor task pods ↔ LocalExecutor;
ECR image ↔ the local `.venv-airflow`. The DAG code itself is unchanged
between the two.

## Round-1 review fix (2026-12-06): the DAGs now run the real pipeline

An external review's top finding was that the Phase 2 orchestration was
a proof-of-pattern only: the producer landed the same 3 hardcoded rows
in a schema the pipeline could not ingest, and the consumer wrote a
marker file instead of building Gold. Fixed and re-proven:

- `scripts/append_batch.py` now writes real batches: 24 orders + their
  order items per run, exactly `pipeline.ORDERS_SCHEMA`, unique
  order_ids across runs (state file), `total_amount` = the sum of the
  order's item lines.
- The consumer task now runs `lakehouse.airflow_job` (subprocess into
  the repo's main venv): seeds Bronze dims, ingests each new batch
  into Silver through the DQ/MERGE path (`backfill.ingest_orders_day`),
  appends items to Bronze, and rebuilds the Gold OBT with
  `pipeline.build_gold`. Processed batches are tracked so a re-trigger
  never double-appends items.
- Live re-proof (evidence/15, 16): `ingest_orders` manual run success
  → `build_gold` run `asset_triggered__2026-12-06T11:51:06...` success;
  the job report shows batch 1 ingested — Silver 24 orders, Gold 36
  OBT rows. A second cycle was interrupted by a sandbox restart
  mid-job (documented in evidence/15); two-batch accumulation is
  covered by `tests/test_airflow_job.py`.
