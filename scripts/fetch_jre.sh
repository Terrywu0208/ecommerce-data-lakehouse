#!/usr/bin/env bash
# Fetch a pinned Temurin 17 JRE into infra/jre (gitignored) for
# environments without a system JDK 17. The download is verified
# against the SHA-256 recorded here (hash of the official Adoptium
# release artifact, verified locally with `java -version` ->
# Temurin-17.0.13+11). If you already have a JDK 17, skip this and
# just set JAVA_HOME.
set -euo pipefail
cd "$(dirname "$0")/.."

URL="https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.13%2B11/OpenJDK17U-jre_x64_linux_hotspot_17.0.13_11.tar.gz"
SHA="4086cc7cb2d9e7810141f255063caad10a8a018db5e6b47fa5394c506ab65bff"
TARBALL="infra/OpenJDK17U-jre_x64_linux_hotspot_17.0.13_11.tar.gz"

if [ -x infra/jre/bin/java ]; then
  echo "ok (cached): infra/jre"
  exit 0
fi
mkdir -p infra
echo "fetching Temurin 17 JRE"
curl -fL -o "$TARBALL" "$URL"
echo "$SHA  $TARBALL" | sha256sum -c -
rm -rf infra/jre.tmp infra/jre
mkdir -p infra/jre.tmp
tar xzf "$TARBALL" -C infra/jre.tmp --strip-components=1
mv infra/jre.tmp infra/jre
rm -f "$TARBALL"
infra/jre/bin/java -version
echo "Set JAVA_HOME=$PWD/infra/jre"
