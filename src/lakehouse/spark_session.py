"""Shared local Spark + Delta Lake session factory.

Runs Spark in local mode with modest memory so the whole pipeline fits in a
small sandbox (no cluster, no Docker, no cloud).

Note: `configure_spark_with_delta_pip` resolves the Delta jars from Maven
Central at session start; the JVM's HTTPS access to Maven is blocked in this
sandbox, so the four Delta 3.2.0 jars were downloaded once with curl into
`infra/jars/` and are passed via `spark.jars` instead. Same Delta version,
same code path afterwards.
"""

import os
from pathlib import Path

# This sandbox's overlay corrupts TCP streams on the IPv4 perspective address
# (Spark RPC fails with "Too large frame"), the same issue documented for
# Kafka/gRPC in the llmops-repro project. Native IPv6 loopback is unaffected,
# so Spark is pinned to [::1].
os.environ.setdefault("SPARK_LOCAL_IP", "::1")

from pyspark.sql import SparkSession  # noqa: E402

_REPO_DIR = Path(__file__).resolve().parents[2]
_JARS_DIR = _REPO_DIR / "infra" / "jars"
_DELTA_JARS = ",".join(str(_JARS_DIR / name) for name in [
    "delta-spark_2.12-3.2.0.jar",
    "delta-storage-3.2.0.jar",
    "delta-kernel-api-3.2.0.jar",
    "delta-kernel-defaults-3.2.0.jar",
])
# hadoop-aws + the AWS SDK bundle let Spark read/write s3a:// paths (used by
# the Phase 2 MinIO smoke test). Downloaded once into infra/jars/ like the
# Delta jars, for the same reason (JVM cannot reach Maven from this sandbox).
_S3A_JARS = ",".join(str(_JARS_DIR / name) for name in [
    "hadoop-aws-3.3.4.jar",
    "aws-java-sdk-bundle-1.12.262.jar",
])

# Spark scratch (shuffle spill, local blocks) must stay under the repo:
# /tmp is a 512 MB tmpfs in this sandbox and fills up at Phase 2 scale.
_SPARK_LOCAL_DIR = str(_REPO_DIR / "data" / "spark-tmp")

# Local MinIO demo endpoint/credentials (Phase 2 scenario 7). DEMO ONLY:
# these are MinIO's well-known default credentials for a throwaway local
# server, not real secrets.
#
# The endpoint is the IPv6 loopback. Two sandbox traps measured in
# scenario 7 (see benchmarks/results-phase2-spark.md):
#   1. This sandbox exports http_proxy/https_proxy env vars pointing at an
#      egress proxy. AWS SDK v1 (1.12.262) honors proxy *environment
#      variables*, and its NO_PROXY matching does not cover the bracketed
#      "[::1]" host — so S3A requests were sent to the egress proxy and
#      reset ("Connection reset" / endless getObjectMetadata retries).
#      get_spark(s3a=True) therefore strips the proxy env vars before the
#      driver JVM is launched.
#   2. JVM TCP streams to 127.0.0.1 are corrupted by the sandbox overlay
#      (plain HttpURLConnection to 127.0.0.1 returns -1 instantly, while
#      [::1] returns 200) — the same issue that pins Spark RPC to [::1].
# MinIO must listen on both stacks (started with --address :9000).
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://[::1]:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")

_DELTA_JAR_NAMES = [
    "delta-spark_2.12-3.2.0.jar", "delta-storage-3.2.0.jar",
    "delta-kernel-api-3.2.0.jar", "delta-kernel-defaults-3.2.0.jar",
]
_S3A_JAR_NAMES = ["hadoop-aws-3.3.4.jar", "aws-java-sdk-bundle-1.12.262.jar"]


def _require_jars(names: list[str]) -> None:
    missing = [n for n in names if not (_JARS_DIR / n).exists()]
    if missing:
        raise FileNotFoundError(
            f"missing jars in {_JARS_DIR}: {missing}. "
            "Run scripts/fetch_deps.sh first (see README quick start).")


def get_spark(app_name: str = "lakehouse", master: str = "local[2]",
              driver_memory: str = "1500m", s3a: bool = False,
              extra_conf: dict[str, str] | None = None) -> SparkSession:
    _require_jars(_DELTA_JAR_NAMES + (_S3A_JAR_NAMES if s3a else []))
    if s3a:
        # Strip the sandbox's egress-proxy env vars before the driver JVM
        # starts: AWS SDK v1 honors them and would route loopback S3A
        # traffic to the proxy, which resets it (see MINIO_ENDPOINT note).
        for var in ("http_proxy", "https_proxy", "all_proxy",
                    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            os.environ.pop(var, None)
    jars = _DELTA_JARS + ("," + _S3A_JARS if s3a else "")
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.driver.host", "[::1]")
        .config("spark.driver.bindAddress", "[::1]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.local.dir", _SPARK_LOCAL_DIR)
        .config("spark.jars", jars)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Retention defaults for every Delta table created in this
        # session (Phase-4 review fix, ADR 0006): the Delta log is kept
        # 30 days and deleted files 7 days, so time-travel rollback
        # (lakehouse.rollback) has a real window to work in and VACUUM
        # can never silently destroy it. Previously there was no
        # retention policy at all, and the one VACUUM in the repo used
        # 0-hour retention in a throwaway benchmark.
        .config("spark.databricks.delta.properties.defaults"
                ".deletedFileRetentionDuration", "interval 7 days")
        .config("spark.databricks.delta.properties.defaults"
                ".logRetentionDuration", "interval 30 days")
    )
    if s3a:
        # S3A against the local MinIO server, via the IPv6 loopback
        # endpoint (see MINIO_ENDPOINT above for why IPv4 fails here).
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
            .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl",
                    "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            # Without an explicit region the AWS SDK tries to detect the
            # bucket region with retried HEAD requests, which stalls for
            # minutes against MinIO; pin it and cap the retry policy.
            .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
            .config("spark.hadoop.fs.s3a.attempts.maximum", "3")
            .config("spark.hadoop.fs.s3a.retry.interval", "1s")
            .config("spark.hadoop.fs.s3a.connection.timeout", "15000")
            .config("spark.hadoop.fs.s3a.socket.timeout", "60000")
        )
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
