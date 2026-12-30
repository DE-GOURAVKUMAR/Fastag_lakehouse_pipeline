#!/usr/bin/env bash
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"
if [[ ! -f .env ]]; then echo "Missing .env" >&2; exit 1; fi
set -a
source .env
set +a
exec "$PROJECT_DIR/.venv/bin/python" "$PROJECT_DIR/src/producer.py" "$@"
