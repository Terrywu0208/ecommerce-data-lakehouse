# ADR 0006 — Retention and lifecycle policy per layer

Status: accepted (Phase 4)

Before this ADR there was no retention policy at all: no table
properties, no scheduled maintenance, and the only VACUUM in the repo
ran with 0-hour retention inside a throwaway compaction benchmark —
which, copied into production, would destroy time travel instantly.

## Policy

| Layer | Policy |
|---|---|
| Landing files | Source of truth for replay; kept indefinitely in this local demo. Production: raw object storage with a stated TTL (e.g. 90 days hot, then archive tier). |
| Bronze | Delta table rebuilt per full ingest; history governed by the table defaults below. Bronze is replayable from landing, so its retention can be the shortest of the warehouse layers. |
| Silver / Gold / quarantine | Delta `logRetentionDuration` = 30 days, `deletedFileRetentionDuration` = 7 days, set as session defaults for every newly created table (`spark_session.get_spark`). |
| Maintenance | OPTIMIZE is run as an explicit, measured operation (Phase 2/3 benchmarks), never silently. VACUUM in production runs at the 7-day default retention with the retention-duration check ENABLED. `vacuum(0)` appears only in the throwaway compaction benchmark/test and is labelled as such in code. |

## Why these numbers

- The rollback runbook (`lakehouse.rollback`) needs a window in
  which a bad batch can be discovered and restored: reconciliation
  runs per load, so discovery is fast; 7 days of deleted-file
  retention is comfortably beyond discovery + decision time, and
  30 days of log retention keeps a month of versions addressable.
- Retention is a cost/recovery trade-off, not a default: longer
  windows cost storage on every table; these values are the smallest
  that keep the demonstrated recovery story true.

## Known limits

- Table properties are set via session defaults at creation time;
  tables created before this policy carry Delta's built-in defaults
  (which are the same 7d/30d values, so behaviour is consistent).
- No scheduled OPTIMIZE/VACUUM job exists in the demo; production
  would run one per layer on a schedule with the retention above.
