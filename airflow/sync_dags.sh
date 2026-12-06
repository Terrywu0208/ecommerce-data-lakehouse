#!/usr/bin/env bash
# GitSync stand-in for local development.
#
# In production (see deploy/k8s/) the official Airflow Helm chart runs a
# git-sync sidecar that mirrors the DAG git repo into the scheduler/worker
# pods. Locally there are no pods, so this script plays the same role:
# it clones airflow/dags.git (bare repo) into airflow/dags-live/ on first
# run and fast-forwards it on every later run. AIRFLOW_HOME's dags_folder
# points at airflow/dags-live/, so after a sync the running scheduler picks
# up new DAG versions on its next parse cycle -- no restart needed.
set -euo pipefail

AIRFLOW_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC_REPO="${AIRFLOW_DIR}/dags.git"
LIVE_DIR="${AIRFLOW_DIR}/dags-live"

if [ -d "${LIVE_DIR}/.git" ]; then
  echo "sync_dags: pulling latest DAGs into ${LIVE_DIR}"
  git -C "${LIVE_DIR}" fetch --quiet origin
  git -C "${LIVE_DIR}" reset --hard --quiet origin/main
else
  echo "sync_dags: cloning ${SRC_REPO} -> ${LIVE_DIR}"
  git clone --quiet "${SRC_REPO}" "${LIVE_DIR}"
fi

echo "sync_dags: live DAGs now at commit $(git -C "${LIVE_DIR}" rev-parse --short HEAD)"
ls -1 "${LIVE_DIR}"
