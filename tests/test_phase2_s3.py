"""Scenario 7: MinIO/S3A smoke test.

Skipped cleanly when the local MinIO server is not reachable. When it is
running: write a Delta table to s3a://lakehouse/warehouse/..., read it
back, and require the row count + amount checksum to match a local copy.

The roundtrip runs in a subprocess on purpose: PySpark fixes the JVM
classpath (spark.jars) at the first session of the Python process, so an
in-process session created after the other test modules could not add the
hadoop-aws jars and would fail with ClassNotFoundException:
S3AFileSystem. A fresh process gets the correct classpath.
"""

import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest

from lakehouse.gen_phase2 import write_micro_batches
from lakehouse.spark_session import MINIO_ENDPOINT

REPO = Path(__file__).resolve().parent.parent


def _minio_up() -> bool:
    try:
        with urllib.request.urlopen(MINIO_ENDPOINT + "/minio/health/live",
                                    timeout=2) as r:
            return r.status == 200
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _minio_up(),
                                reason="local MinIO not running")


def test_delta_roundtrip_on_minio(tmp_path):
    pytest.importorskip("boto3")
    csv_file = write_micro_batches(tmp_path / "micro", n_batches=1,
                                   rows_per_batch=200)[0]
    s3_path = f"s3a://lakehouse/warehouse/test_smoke_{int(time.time())}"
    code = (
        "import json, sys;"
        "from lakehouse.phase2_bench import bench_s3;"
        f"r = bench_s3({str(csv_file)!r}, {s3_path!r});"
        "print('RESULT_JSON:' + json.dumps(r))"
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO / "src")
    proc = subprocess.run([sys.executable, "-c", code], cwd=REPO, env=env,
                          capture_output=True, text=True, timeout=600)
    assert proc.returncode == 0, proc.stderr[-3000:]
    line = [ln for ln in proc.stdout.splitlines()
            if ln.startswith("RESULT_JSON:")][0]
    result = json.loads(line[len("RESULT_JSON:"):])
    assert result["match"] is True
    assert result["s3_rows"] == result["local_rows"] == 200
    assert result["s3_sum"] == result["local_sum"]
