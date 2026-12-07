# ADR 0005 — Table format: Delta Lake, and when Iceberg would win

Status: accepted (Phase 4 — the choice existed since Phase 1; this ADR
records it, because "why Delta and not Iceberg" is a first-class
interview question and previously had no written answer)

## Decision

Delta Lake 3.2 on Spark, for every layer (Bronze/Silver/Gold/quarantine).

## Why

- The workload is upsert-dominated: Silver MERGE on `order_id`, CDC
  with `WHEN MATCHED DELETE`, SCD Type 2 history. Delta's MERGE
  ergonomics from Spark (`DeltaTable.merge`, schema evolution on the
  merge, operation metrics per commit) are the most direct fit, and
  the Phase 1–3 measurements (write amplification, partition-predicate
  scan pruning) are all expressed in Delta's mechanics.
- The stack this project reproduces is the Databricks-shaped one;
  Delta is its native format, and the DQ library used (DQX check
  functions) comes from the same ecosystem.
- Time travel + `restoreToVersion` is a load-bearing feature here:
  the bad-batch rollback path (`lakehouse.rollback`) and its
  regression test depend on it.
- Single-engine reality: everything runs on Spark locally. Iceberg's
  biggest structural advantage — engine neutrality — buys nothing
  until a second engine actually shows up.

## What Iceberg would win, honestly

- Multi-engine access (Trino/Athena/Flink/DuckDB reading the same
  tables through a REST catalog) — the moment BI moves off Spark,
  this becomes the deciding factor.
- Hidden partitioning and partition evolution without rewriting
  data; Delta's answer (liquid clustering) is Databricks-first.
- No vendor gravity: Delta's best tooling increasingly assumes a
  Databricks workspace (this repo already felt that with DQX's
  `DQEngine`).

## Re-evaluation triggers

Adopting a second query engine, needing partition evolution on Gold,
or a platform standard mandating Iceberg. The layer boundaries
(Bronze/Silver/Gold as directories of tables + the reconciliation
contract) are format-agnostic, so a migration is a table-by-table
conversion, not a redesign.
