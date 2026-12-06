#!/usr/bin/env bash
# Start the local Phase 2 Airflow stack (standalone mode: api-server +
# scheduler + dag-processor + triggerer, LocalExecutor, sqlite metadata DB).
#
# IMPORTANT sandbox quirk: the parent shell exports HTTP_PROXY/HTTPS_PROXY
# pointing at an egress proxy, and its NO_PROXY value contains bracketed IPv6
# entries that break the Airflow Task SDK's httpx URL parsing -- task
# supervisors then cannot reach the Execution API on 127.0.0.1:8080 and every
# task fails with "Could not reach the Execution API server ... timed out".
# Airflow components here only talk to localhost, so all proxy variables are
# stripped for the Airflow processes.
set -euo pipefail

AIRFLOW_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "${AIRFLOW_DIR}")"

export AIRFLOW_HOME="${AIRFLOW_DIR}"
export PATH="${REPO_ROOT}/.venv-airflow/bin:${PATH}"
unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY all_proxy ALL_PROXY
export no_proxy="127.0.0.1,localhost"
export NO_PROXY="127.0.0.1,localhost"

cd "${REPO_ROOT}"
exec airflow standalone
