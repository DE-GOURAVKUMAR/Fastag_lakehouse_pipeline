#!/usr/bin/env bash
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"
if [[ ! -f .env ]]; then
  echo "Missing .env. Copy .env.example to .env and configure it first." >&2
  exit 1
fi
LOCAL_CHECKPOINT_OVERRIDE="${SPARK_LOCAL_CHECKPOINT_DIR:-}"
set -a
# shellcheck disable=SC1091
source .env
set +a
if [[ -n "$LOCAL_CHECKPOINT_OVERRIDE" ]]; then
  export CHECKPOINT_DIR="$LOCAL_CHECKPOINT_OVERRIDE"
fi
if [[ -x "$PROJECT_DIR/.venv/bin/spark-submit" ]]; then
  SPARK_SUBMIT="$PROJECT_DIR/.venv/bin/spark-submit"
else
  SPARK_SUBMIT="$(command -v spark-submit || true)"
fi
if [[ -z "$SPARK_SUBMIT" ]]; then
  echo "spark-submit not found. Install requirements.txt in .venv first." >&2
  exit 1
fi
exec "$SPARK_SUBMIT" \
  --master "${SPARK_MASTER:-local[4]}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-4g}" \
  --conf "spark.sql.shuffle.partitions=${SPARK_SHUFFLE_PARTITIONS:-8}" \
  --conf "spark.driver.maxResultSize=1g" \
  "$@"
