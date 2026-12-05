#!/usr/bin/env bash
# Run the whole stack locally without Docker (all services on 127.0.0.1).
# Usage: ./examples/run_local.sh   (Ctrl-C stops all three processes)
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
if [ ! -x "$PY" ]; then
  echo "No virtualenv at $PY. Create one first:" >&2
  echo "  python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt" >&2
  exit 1
fi

pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

LICENSE_SERVICE_ID=synthesis LICENSE_FEATURE=synthesis \
  "$PY" -m uvicorn license_service.app:app --host 127.0.0.1 --port 9101 &
pids+=($!)
LICENSE_SERVICE_ID=timing LICENSE_FEATURE=timing \
  "$PY" -m uvicorn license_service.app:app --host 127.0.0.1 --port 9102 &
pids+=($!)
LICENSE_SERVICES='{"synthesis":"http://127.0.0.1:9101","timing":"http://127.0.0.1:9102"}' \
LICENSE_TIMEOUT_SECONDS=5 BUILD_SECONDS=3 \
  "$PY" -m uvicorn booking_service.app:app --host 127.0.0.1 --port 9200 &
pids+=($!)

echo "license services:  9101 (synthesis), 9102 (timing)"
echo "booking service:   9200  -> http://127.0.0.1:9200/docs"
echo "press Ctrl-C to stop"
wait
