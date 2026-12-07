# ADR 0007 — Gold serving contract: PII, orphans, incremental refresh

Status: accepted (Phase 4)

Phase 4 review found three ways the Gold layer behaved unlike a
production BI table. This ADR records the contract that replaced them;
all three are implemented in `pipeline._obt_rows` / `build_gold*` and
regression-tested in `tests/test_phase4_hardening.py`.

## 1. No direct identifiers in Gold

Gold previously published `customer_name` in plaintext to the BI
layer. Now:

- `customer_name` and `email` never leave the restricted dimension
  side (Bronze customers / the SCD2 table). The UCI feed used in
  Phase 4 carries no names at all, which is the normal case: BI does
  not need them.
- Gold carries `customer_id` only as the internal join/reconciliation
  key, plus `customer_key` = SHA-256 of the id as the pseudonymous
  key BI tools should group by.
- Documented limit: the SCD2 dimension retains email in every
  historical version (that is what SCD2 is for); a production
  erasure request would need a targeted DELETE + VACUUM of history,
  which conflicts with immutability and must be a deliberate,
  audited procedure — stated here so the tension is on the record.

## 2. Orphans are data, not silence

Dimension joins are LEFT joins. A line whose customer or product has
not landed is written to the Gold orphans table (`order_id, item_id,
customer_id, product_id, orphan_reason`) and excluded from the OBT
explicitly. Reconciliation accounts for it:

    Silver orders with items == Gold orders + orphan orders

in total, per day, and at the freshness edge. When the dimension
lands, a Gold refresh binds the order and clears the orphan. The
previous inner joins dropped such orders with no trace — the single
most production-unlike behaviour found in the Phase 4 review.

## 3. Partition refresh is the default serving path

`build_gold` (full rebuild) remains the bootstrap/backfill path.
Steady-state refreshes use `build_gold_partition_refresh(dates)`:
recompute the affected `order_date` partitions and overwrite just
those via Delta `replaceWhere`. The Airflow job uses it for every
batch after the first. A per-order variant
(`build_gold_incremental`) also exists for small, scattered
correction sets.

Measured at fixture scale (197k Silver orders, 393k Gold rows, a
20%-of-table one-day refresh, median of 3, checksum-gated —
`benchmarks/results-phase4.md`): full rebuild 19.07 s, partition
refresh 34.38 s, per-order incremental 83.91 s. **At this scale the
full rebuild is fastest** — the table is small and the delta is
unrealistically large. The partition path ships anyway because the
decision is a function of table size × delta fraction: it is the
right shape for day-grain batches (idempotent, touches only the
day's partitions), it beats the per-order path 2.4×, and the regime
where it beats a rebuild (large Gold, ~1% daily delta) is the
production norm — a regime this sandbox does not reach, recorded
here so nobody quotes the strategy without the caveat.
