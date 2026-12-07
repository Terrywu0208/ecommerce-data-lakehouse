# ADR 0003 — Orchestration: Airflow Assets over cron; DAG delivery via GitSync pattern

Status: accepted (Phase 2, proven locally; Kubernetes shape is a deploy
artifact, not executed — see deploy/k8s/)

## Context
The original design ran DAGs on fixed cron schedules and rebuilt a
container image for every DAG change. Both are friction production
teams recognise: cron fires whether or not the data arrived, and image
rebuilds make a one-line DAG fix a deployment.

## Decision
- The consumer DAG (`build_gold`) is scheduled on the producer's
  dataset Asset (`delta://silver/orders`), not on a timetable. Proven:
  `asset_triggered` run ids in airflow/evidence/ — two cycles of the
  original marker-era DAGs, and one complete live cycle of the real
  pipeline job after the round-1 fix (a second real-job cycle was
  interrupted by a sandbox service restart, documented in
  airflow/evidence/15; two-batch accumulation of the real job is
  covered by `tests/test_airflow_job.py`, not by a second live run).
- DAG source lives in a git repo and is synced into the scheduler's
  DAG folder by a GitSync-pattern script; a committed DAG change was
  picked up in ~2 s with the scheduler process never restarted (same
  PID before/after, airflow/evidence/10–14).

## Scope honesty
The DAGs run the real pipeline code at demo scale (24-order batches):
the producer lands pipeline-schema batches and the consumer runs
`lakehouse.airflow_job` (Silver ingest + Gold rebuild) — wired after a
review found the original proof used a marker-file consumer. Airflow
here is standalone/LocalExecutor on sqlite; the KubernetesExecutor +
git-sync sidecar shape exists only as validated YAML in deploy/k8s/.

## Consequences
- The consumer only runs when new data actually lands; an empty or
  failed producer run triggers no Gold rebuild (and no cost).
- DAG changes ship as git commits, not image rebuilds — but that also
  means DAG code is only as reviewed as the repo's commit process; the
  bare-repo sync has no CI gate in this local proof.
- Asset scheduling couples the two DAGs through the asset URI
  (`delta://silver/orders`): renaming it silently breaks the trigger,
  so the URI is defined once in `shared_assets.py`.
- The job the consumer runs is crash/retry-safe (per-batch atomic
  state + idempotent items append in `lakehouse.airflow_job`), because
  asset-triggered retries are the normal failure path, not an edge
  case.
