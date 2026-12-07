# Phase 3 baseline profile

Workload: Phase 3 dataset — 2,010,000 order rows written by the
generator (1,970,000 clean after DQ), 3,999,890 order items,
50,000 customers, 2,000 products, 20 days. Pipeline defaults as of
Phase 2 (Spark 3.5.3 local[2], driver 2g, shuffle.partitions=4,
AQE on by default, no explicit join hints). Profile parsed from
the Spark event log of the baseline build application.

## Step wall times (baseline build)

| step | seconds |
|---|---|
| bronze | 56.79 |
| silver | 59.19 |
| silver_part | 29.72 |
| gold | 50.77 |

## Application totals (event log, all task metrics summed)

- tasks: 1308
- executor run time: 290.4 s
- shuffle write: 539.8 MB
- shuffle read: 539.8 MB
- input read: 1213.2 MB
- spill: 0.0 MB

> **Correction (round-1 review):** the application above builds FOUR
> steps, including `silver_part` — a second, partitioned copy of Silver
> that exists only for the benchmarks. The production pipeline path
> (bronze → silver → gold) accounts for **353.2 MB** of the shuffle
> (0 + 164.2 + 189.0 per the table below) and 882.3 MB of input; the
> 539.8 MB figure is the whole benchmark application, extra copy
> included, and should not be quoted as the pipeline's shuffle. The
> per-step attribution (tasks finishing inside each step's wall-clock
> window) also sums to slightly less than the application totals —
> tasks straddling a window boundary are counted in the totals but in
> no step. Stage names in the hottest-stages table are as the event
> log records them (`save at <unknown>:0` = a Delta write stage; the
> step column of the per-step table is the reliable attribution).

## Per-step task-metric attribution (tasks finishing in step window)

| step | tasks | exec s | shuffle w MB | shuffle r MB | input MB | spill MB |
|---|---|---|---|---|---|---|
| bronze | 24 | 64.4 | 0.0 | 0.0 | 474.2 | 0.0 |
| silver | 325 | 86.0 | 164.2 | 164.2 | 277.2 | 0.0 |
| silver_part | 324 | 42.3 | 164.2 | 164.2 | 277.2 | 0.0 |
| gold | 424 | 77.1 | 189.0 | 189.0 | 130.9 | 0.0 |

## Hottest stages (by summed executor run time)

| stage | tasks | exec s | shuffle w MB | shuffle r MB | input MB | spill MB | task ms med | p95 | max | max/med | name |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 107 | 4 | 46.0 | 0.0 | 133.8 | 0.0 | 0.0 | 11558 | 14006 | 14006 | 1.21 | save at <unknown>:0 |
| 4 | 2 | 30.6 | 0.0 | 0.0 | 115.2 | 0.0 | 15566 | 15566 | 15566 | 1.00 | save at <unknown>:0 |
| 27 | 2 | 30.6 | 64.0 | 0.0 | 49.2 | 0.0 | 15336 | 15341 | 15341 | 1.00 | save at <unknown>:0 |
| 9 | 2 | 25.1 | 0.0 | 0.0 | 117.1 | 0.0 | 12642 | 12645 | 12645 | 1.00 | save at <unknown>:0 |
| 61 | 2 | 15.8 | 0.0 | 64.0 | 0.0 | 0.0 | 7922 | 7933 | 7933 | 1.00 | save at <unknown>:0 |
| 29 | 2 | 13.8 | 0.0 | 64.0 | 0.0 | 0.0 | 6998 | 7007 | 7007 | 1.00 | save at <unknown>:0 |
| 37 | 4 | 11.2 | 0.0 | 64.3 | 49.2 | 0.0 | 2857 | 3084 | 3084 | 1.08 | save at <unknown>:0 |
| 26 | 50 | 7.0 | 0.0 | 0.0 | 0.0 | 0.0 | 169 | 307 | 936 | 5.54 | $anonfun$recordDeltaOperationInternal$1 at DatabricksLogging |
| 143 | 50 | 6.2 | 0.0 | 0.0 | 0.0 | 0.0 | 112 | 325 | 713 | 6.39 | collect at /home/hatch/workspace/lakehouse-repro/src/lakehou |
| 53 | 4 | 6.0 | 0.0 | 18.0 | 32.4 | 0.0 | 1510 | 1575 | 1575 | 1.04 | count at <unknown>:0 |
| 59 | 2 | 6.0 | 64.0 | 0.0 | 49.2 | 0.0 | 3004 | 3017 | 3017 | 1.00 | save at <unknown>:0 |
| 35 | 2 | 5.7 | 64.3 | 0.0 | 49.2 | 0.0 | 2854 | 2899 | 2899 | 1.02 | save at <unknown>:0 |
| 69 | 4 | 5.5 | 0.0 | 64.3 | 49.2 | 0.0 | 1402 | 1420 | 1420 | 1.01 | save at <unknown>:0 |
| 135 | 2 | 5.3 | 22.5 | 0.0 | 18.2 | 0.0 | 2671 | 2682 | 2682 | 1.00 | collect at /home/hatch/workspace/lakehouse-repro/src/lakehou |
| 41 | 2 | 5.2 | 17.9 | 0.0 | 48.6 | 0.0 | 2584 | 2646 | 2646 | 1.02 | count at <unknown>:0 |
