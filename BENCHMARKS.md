# Benchmarks — one-page summary

Every number in this repo traces to a row below. Detail, methodology
and caveats live in the linked files; the summary does not upgrade any
claim beyond what the detail supports. Environment for all runs:
Spark 3.5.3 `local[2]`, Delta Lake 3.2.0, Temurin 17, sandbox VM
(~1.5 CPU effective, ~6.4 GB RAM). Absolute wall times are
same-machine ratios only; structural metrics (Delta operation metrics,
bytes scanned) are the portable figures.

| Question | Scale | Result | Verdict | Detail |
|---|---|---|---|---|
| CDC with deletes + SCD2 + reconciliation | 2,000 U / 1,000 I / 500 D | Delta metrics match ground truth exactly; reconciliation raises on a deliberately dropped day | **Proven (categorical, not statistical)** | [results-phase2-spark.md §2](benchmarks/results-phase2-spark.md) |
| Does MERGE beat a full overwrite? | 197k rows, unpartitioned | MERGE 12.69 s vs overwrite 8.47 s; MERGE rewrote 187k/197k rows | **No — MERGE loses unpartitioned** | [results.md](benchmarks/results.md) |
| Does partitioning fix MERGE write amplification? | 1M rows, one-day 20k feed | Rows copied 984,000 → 89,400 (11.0×), bytes written 22.4 → 2.3 MB; wall flat | **Yes for write amplification, not wall time** | [results-phase2-spark.md §1](benchmarks/results-phase2-spark.md) |
| Does the partition predicate speed up MERGE? | 1.97M rows, one-day 20k feed | scanTimeMs median 4,251 → 2,581 ms (−39%, 5 interleaved rounds, warm session); execution −26%; wall flat | **Scan yes, wall no** | [results-phase3.md §(b).2](benchmarks/results-phase3.md) |
| Idempotent backfill (duplicate + late day) | 3 days | Silver/Gold checksums identical to single-run baseline | **Proven** | [results-phase2-spark.md §3](benchmarks/results-phase2-spark.md) |
| DQ quarantine accuracy | 201k rows, 4,000 injected anomalies | Quarantine = ground truth exactly, per rule (4,000/4,000) | **Proven** | [results.md](benchmarks/results.md) |
| Date-range BI query scan | 3.9M-row Gold | 38.9 MB → 5.8 MB scanned (6.7×) via `order_date` partitioning | **Win (bytes)** | [results-phase3.md §(b).3](benchmarks/results-phase3.md) |
| Per-customer BI query scan | 3.9M-row Gold | 29.8 MB → 3.5 MB (8.5×) via ZORDER + OPTIMIZE capped at 16 MB files; default OPTIMIZE (one file) skipped nothing (28.1 MB) | **Win (bytes), mechanism = file layout** | [results-phase3.md §(b).3](benchmarks/results-phase3.md) |
| Do the byte wins convert to wall time at 10× scale? | 39.4M-row Gold (10× union) | Bytes hold (Q1 387→58 MB, Q2 552→76 MB); wall now converts partially: Q1 4.11→2.76 s (1.5×), Q2 14.51→11.31 s (1.3×); each layout loses on the other pattern. **Caveat (round 4): the 10× table is a key-shifted self-union whose `order_ts`/`item_id` were not shifted — directional evidence, not a genuinely generated 200-day dataset; see §(d)** | **Yes, partially — measured, with caveat** | [results-phase3.md §(d)](benchmarks/results-phase3.md) |
| Gold build tuning (broadcast hints, AQE, shuffle partitions) | 2.0M orders | All flat; shuffle identical at 189.0 MB (dims already auto-broadcast) | **Measured flat, not shipped** | [results-phase3.md §(b).1](benchmarks/results-phase3.md), [ADR 0004](docs/adr/0004-rejected-tunings.md) |
| Salting for hot-key skew | 600k items, hot key 40% | Simulated partition imbalance 5.92× → 1.45×; wall time worse | **Measured, not adopted** | [results-phase2.md](benchmarks/results-phase2.md) |
| OPTIMIZE compaction for small files | 10k rows, 54 files | 54 → 6 files; scan flat (startup-bound at this scale) | **File count yes, scan no** | [results-phase2.md](benchmarks/results-phase2.md) |
| Airflow Assets vs cron; DAG hot-reload | local Airflow 3.4 | Asset scheduling proven over two cycles in the marker era; the real pipeline job completed one full live asset-triggered cycle (a second was interrupted by a sandbox restart); two-batch accumulation is proven by pytest; DAG change live in ~2 s, scheduler never restarted | **Proven locally** | [airflow/PHASE2.md](airflow/PHASE2.md) |
| End-to-end pipeline wall time, baseline vs optimized | 2.0M orders | ~172 s vs ~184 s (single run each — directional only) | **No wall-clock win claimed** | [results-phase3.md §(c)](benchmarks/results-phase3.md) |
| Same DQ rules on REAL data (UCI Online Retail) | 541,909 lines → 25,900 invoices (2010–2011) | Quarantine 7,364 (28.4%): 3,838 negative totals (real cancellations/returns), 3,710 no-customer invoices; Gold 397,924 rows; reconciliation passes incl. per-day + freshness | **Proven — and the rules' blind spots exposed** | [results-phase4.md](benchmarks/results-phase4.md) |
| Gold refresh: which strategy? | 197k Silver orders, 393k Gold rows, one-day refresh (20% delta) | Full rebuild 19.07 s < partition refresh (replaceWhere) 34.38 s < per-order delete+append 83.91 s (medians of 3, checksum-identical) | **Full rebuild wins at this scale; partition refresh ships for day-grain shape, per-order measured and rejected as default** | [results-phase4.md](benchmarks/results-phase4.md), [phase4/gold_refresh.json](benchmarks/phase4/gold_refresh.json) |

Phase-4 wording notes: the per-customer Z-ordering result above is a
measured **alternative layout**, not the shipped Gold default (the
default is `order_date` partitioning only; each layout loses on the
other access pattern, §(d) of results-phase3). The CDC row's feed ran
against the 197k-row Phase-1 Silver table and the DQ row against the
201k-row Phase-1 run — the 2.0M scale belongs to the Phase-3 pipeline
profile; the three scales are different runs and are labelled as such
wherever they are quoted.
