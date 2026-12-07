# ADR 0002 — MERGE: add the partition predicate; handle partition-moving corrections as delete+insert

Status: accepted (Phase 3; correctness fix added in the round-1 review)

## Context
Phase 1 showed an unpartitioned Delta MERGE losing to a full overwrite
(12.69 s vs 8.47 s) because it rewrote 187,000 of 197,000 rows. Phase 2
showed partitioning Silver by `order_date` cuts rows copied 11× for a
single-day feed (984,000 → 89,400). The remaining cost was the target
scan: a merge condition on `order_id` alone cannot prune partitions.

## Decision
`apply_delta_merge(..., partition_col="order_date")` adds the partition
column to the merge condition so Delta prunes the target scan to the
feed's partitions. Scan-time effect is reported per run in
benchmarks/results-phase3.md (re-measured with warm session, 5
interleaved rounds, independent ground-truth gate in
`lakehouse.merge_ab2`).

## The correctness trap this creates — and the handling
With the partition column in the condition, a correction that *moves*
an order to a different date can never match its old row: the merge
would insert a duplicate. `apply_delta_merge` therefore first deletes
target rows whose `order_id` appears in the feed under a different
partition value, and lets the merge re-insert them (delete+insert —
the standard handling for partition-key changes). Covered by
`test_merge_partition_move_does_not_duplicate`.

## Rejected alternative
ZORDER(order_id) inside the partition, on top of the predicate:
measured flat (the day's updates span the partition's full key range,
so every file is rewritten regardless of clustering), plus a one-time
OPTIMIZE cost. Not shipped.
