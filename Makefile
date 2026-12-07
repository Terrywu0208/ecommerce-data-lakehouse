# One-command paths. Requires: Python 3.12, JDK 17 (JAVA_HOME set —
# e.g. a Temurin 17 install; on the author's sandbox this is a tarball
# install under infra/jre, see scripts/fetch_jre.sh).
PY ?= .venv/bin/python

.PHONY: setup test smoke bench fetch-deps
setup: fetch-deps
	python3 -m venv .venv
	.venv/bin/pip install -r requirements.txt

fetch-deps:
	bash scripts/fetch_deps.sh

smoke:  ## Phase 1 pipeline end-to-end on generated data
	PYTHONPATH=src $(PY) -m lakehouse.generate_data
	PYTHONPATH=src $(PY) -m lakehouse.pipeline

test:  ## full suite (~13 min; the S3A test skips unless MinIO is up)
	PYTHONPATH=src $(PY) -m pytest tests/ -q

bench:  ## Phase 1 MERGE benchmark
	PYTHONPATH=src $(PY) -m lakehouse.benchmark_merge
