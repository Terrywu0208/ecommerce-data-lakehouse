# ADR 0001 — Gold layout: partition by order_date; ZORDER only with a capped OPTIMIZE file size

Status: accepted (Phase 3, measured)

## Context
The Gold One Big Table serves two dominant BI patterns: date-range
revenue (Q1) and per-customer lookup (Q2). Both were full scans on the
unpartitioned table (38.9 MB and 29.8 MB scanned at 3.9M rows).

## Decision
- `build_gold` writes Gold partitioned by `order_date` (Q1: 38.9 → 5.8 MB
  scanned, 6.7×, via partition pruning).
- For the customer-lookup pattern, ZORDER(customer_id) is applied with
  OPTIMIZE capped at 16 MB files (Q2: 29.8 → 3.5 MB, 8.5×).

## Why the file-size cap is part of the decision
Default OPTIMIZE compacted the whole table into ONE file spanning
customer_id 1–50,000, so Z-ordering skipped nothing (28.1 MB scanned —
measured). Capping the target file size produced 7 files with
near-disjoint customer ranges, and only then did file skipping work.
File layout, not the ZORDER keyword, is the mechanism.

## Consequences
- A full-scan control query (Q3) is unchanged on every layout — the
  layouts do not tax the patterns they are not aimed at.
- Partitioned Gold costs slightly more to build on this 2-core sandbox
  (Phase 3 e2e, single run: Gold step 50.8 s → 63.7 s); the win is
  per-query bytes, which is the metric that transfers to per-byte-priced
  scan engines. See benchmarks/results-phase3.md.
