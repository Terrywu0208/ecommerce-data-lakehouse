# ADR 0004 — Tunings measured flat and deliberately NOT shipped

Status: accepted (Phase 3)

The baseline event-log profile (pipeline path: 353 MB shuffle, 0 spill,
no stage with a binding straggler at local[2]) said the Gold build's
189 MB shuffle is the orders ⨝ items hash shuffle. Against that
profile, the standard tuning knobs were each measured (warmup discarded,
median of 3, checksum gate) and changed nothing:

| Tuning | Result | Why (from the profile) |
|---|---|---|
| Broadcast hints on customers/products | flat (shuffle identical, 189.0 MB) | dimensions were already auto-broadcast; the shuffle is the fact-to-fact join |
| AQE on/off | flat | no skew, no spill — nothing to adapt |
| spark.sql.shuffle.partitions 200 (default) | worse (34.6 s vs 31.4 s) | task overhead at this scale |
| shuffle.partitions sweep on a Gold *aggregation* | 2.38 s → 1.40 s at sp=200 | real, but did not transfer to the build; not shipped as a build default |
| Salting for the Phase 2 hot-key scenario | imbalance 5.92× → 1.45×, wall time worse | the job was not straggler-bound; fixing the proxy metric did not fix time |
| ZORDER(order_id) for MERGE | flat | updates span the partition's full key range (ADR 0002) |

Lesson recorded for the interview story: the profile, not the tuning
guide, decides what ships. Each of these would have been a plausible
"optimization" bullet if it had been shipped unmeasured.
