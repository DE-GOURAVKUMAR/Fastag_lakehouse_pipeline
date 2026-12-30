#!/usr/bin/env bash
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"
if [[ ! -f .env ]]; then
  echo "Missing .env. Copy .env.example and configure AWS/EMR settings first." >&2
  exit 1
fi
set -a
# shellcheck disable=SC1091
source .env
set +a
export FASTAG_PROJECT_DIR="$PROJECT_DIR"
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow-fastag-lab}"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_DIR/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
exec airflow standalone
