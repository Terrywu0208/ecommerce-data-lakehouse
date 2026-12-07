"""Delta time-travel rollback: the bad-batch recovery path (Phase 4).

Until this module existed, the repo used Delta's history only to read
MERGE operation metrics — there was no demonstrated way to recover
from a bad batch, which is the canonical production reason to pick a
table format with time travel at all. The runbook is the production
one, and `tests/test_phase4_hardening.py` exercises it end to end:

1. Note the table's current version (`table_version`) before a load.
2. Land the batch; downstream checks (reconciliation) fail.
3. `restore_to_version` rolls the table back to the pre-batch version.
4. Re-run reconciliation — it passes; checksums match the pre-batch
   state exactly.

Retention is what makes this possible: session defaults keep the
Delta log 30 days and deleted files 7 days (see `spark_session.py`,
ADR 0006). Rolling back beyond the retained window is not possible,
which is why the window is a policy, not an accident.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import SparkSession


def table_version(spark: SparkSession, path: str) -> int:
    """Current Delta version of the table at `path`."""
    hist = DeltaTable.forPath(spark, path).history(1).collect()
    return int(hist[0]["version"])


def restore_to_version(spark: SparkSession, path: str, version: int) -> int:
    """Restore the table at `path` to `version`; return the new version.

    The restore is itself a new Delta commit (history is never
    rewritten), so the bad batch remains auditable in `DESCRIBE
    HISTORY` after recovery.
    """
    dt = DeltaTable.forPath(spark, path)
    dt.restoreToVersion(version)
    return table_version(spark, path)
