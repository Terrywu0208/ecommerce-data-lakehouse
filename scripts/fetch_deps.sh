#!/usr/bin/env bash
# Fetch the binary dependencies that are NOT in git: the Delta/S3A jars
# (passed to Spark via spark.jars because the JVM cannot reach Maven from
# every environment) and the MinIO server binary. Versions are pinned and
# every download is verified against the SHA-256 recorded here — the
# values below are the hashes of the artifacts this repo's benchmarks
# were measured with.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p infra/jars infra/minio

MVN=https://repo1.maven.org/maven2
fetch() {  # url dest sha256
  if [ -f "$2" ] && echo "$3  $2" | sha256sum -c - >/dev/null 2>&1; then
    echo "ok (cached): $2"
    return
  fi
  echo "fetching $2"
  curl -fL -o "$2" "$1"
  echo "$3  $2" | sha256sum -c -
}

fetch "$MVN/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar" \
  infra/jars/delta-spark_2.12-3.2.0.jar \
  51d473537d1bc10c81f48b03d8e2a6b604e1b421a70835ec12e917a4245a31d5
fetch "$MVN/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar" \
  infra/jars/delta-storage-3.2.0.jar \
  58aab63eba7736fea9e03eafb0dde6704a34a70f570c1a69ab8e4012c25a95d4
fetch "$MVN/io/delta/delta-kernel-api/3.2.0/delta-kernel-api-3.2.0.jar" \
  infra/jars/delta-kernel-api-3.2.0.jar \
  afa3507d026a6ec705a8aaca9611be057c4deaef03660d6340436d9ccc551e3d
fetch "$MVN/io/delta/delta-kernel-defaults/3.2.0/delta-kernel-defaults-3.2.0.jar" \
  infra/jars/delta-kernel-defaults-3.2.0.jar \
  2dfa50f4dcc6dc56d4e522c6dcbca768fbf5857519e7d4d2cfe7f9752dc4c500
fetch "$MVN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" \
  infra/jars/hadoop-aws-3.3.4.jar \
  53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a
fetch "$MVN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" \
  infra/jars/aws-java-sdk-bundle-1.12.262.jar \
  873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5

# dl.min.io no longer serves binaries (returns a "410 Gone" stub); use
# the GitHub release asset.
fetch "https://github.com/minio/minio/releases/download/RELEASE.2025-04-22T22-12-26Z/minio.linux-amd64.RELEASE.2025-04-22T22-12-26Z" \
  infra/minio/minio \
  53e2a2cb16c5366ea6fbbc479c19ddb4c6a0948273e752f740fb1fbf27bb817c
chmod +x infra/minio/minio
echo "all dependencies fetched and verified"
