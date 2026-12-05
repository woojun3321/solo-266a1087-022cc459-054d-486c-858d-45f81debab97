#!/usr/bin/env bash
# Sequential walkthrough of the booking service against a running Compose stack.
# Assumes: docker compose up --build   (stack healthy on localhost:9200/9101/9102)
set -euo pipefail

BOOKING=${BOOKING:-http://127.0.0.1:9200}
SYN=${SYN:-http://127.0.0.1:9101}
TIM=${TIM:-http://127.0.0.1:9102}
JQ_BIN=$(command -v jq || true)

say() { printf '\n### %s\n' "$*"; }
json_get() {
  # pretty-print if jq is available, else raw
  if [ -n "$JQ_BIN" ]; then "$JQ_BIN" "$@"; else cat; fi
}

say "1. Health: booking service can see both license services"
curl -sS "$BOOKING/healthz" | json_get .

say "2. Operator view: actual seat occupancy on both license services"
curl -sS "$BOOKING/seats" | json_get .

say "3. Submit a both-feature job (synthesis + timing)"
JOB=$(curl -sS -X POST "$BOOKING/jobs" -H 'Content-Type: application/json' \
  -d '{"name":"night-shift-42","features":["synthesis","timing"]}')
echo "$JOB" | json_get .
JOB_ID=$(printf '%s' "$JOB" | python3 -c 'import json,sys;print(json.load(sys.stdin)["job_id"])')
echo "job id: $JOB_ID"

say "4. While it builds, both seats are occupied by this job"
sleep 1
curl -sS "$BOOKING/seats" | json_get '.services | to_entries[] | {feature: .key, occupied: .value.occupied, holders: [.value.seats[].holder_id]}'

say "5. Submit a second both-feature job while the first builds -> refused, no build"
SECOND=$(curl -sS -X POST "$BOOKING/jobs" -H 'Content-Type: application/json' \
  -d '{"name":"night-shift-43","features":["synthesis","timing"]}')
SECOND_ID=$(printf '%s' "$SECOND" | python3 -c 'import json,sys;print(json.load(sys.stdin)["job_id"])')
for _ in $(seq 1 40); do
  STATE=$(curl -sS "$BOOKING/jobs/$SECOND_ID" | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])')
  [ "$STATE" = "succeeded" ] || [ "$STATE" = "failed" ] && break
  sleep 0.25
done
curl -sS "$BOOKING/jobs/$SECOND_ID" | json_get '{status,failure,result}'

say "6. Wait for the first job to finish; seats return"
for _ in $(seq 1 40); do
  STATE=$(curl -sS "$BOOKING/jobs/$JOB_ID" | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])')
  [ "$STATE" = "succeeded" ] || [ "$STATE" = "failed" ] && break
  sleep 0.25
done
curl -sS "$BOOKING/jobs/$JOB_ID" | json_get '{status,result,cleanup:{ok:.cleanup.ok,remaining:.cleanup.remaining_after_recover},build:{started:.build.started,exit_code:.build.exit_code,log:.build.log}}'
curl -sS "$BOOKING/seats" | json_get '.services | to_entries[] | {feature: .key, occupied: .value.occupied}'

say "7. Failure drill: make synthesis slower than the acquire timeout, then submit both-feature job"
curl -sS -X POST "$SYN/admin/fault" -H 'Content-Type: application/json' \
  -d '{"slow_response_ms":6000}' | json_get .fault
SLOW=$(curl -sS -X POST "$BOOKING/jobs" -H 'Content-Type: application/json' \
  -d '{"name":"slow-probe","features":["synthesis","timing"]}')
SLOW_ID=$(printf '%s' "$SLOW" | python3 -c 'import json,sys;print(json.load(sys.stdin)["job_id"])')
for _ in $(seq 1 40); do
  STATE=$(curl -sS "$BOOKING/jobs/$SLOW_ID" | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])')
  [ "$STATE" = "succeeded" ] || [ "$STATE" = "failed" ] && break
  sleep 0.25
done
curl -sS "$BOOKING/jobs/$SLOW_ID" | json_get '{status,failure,result,cleanup:{ok:.cleanup.ok,remaining:.cleanup.remaining_after_recover,recovered:.cleanup.recovered}}'

say "8. Independent timing-only job still starts and finishes while synthesis is slow"
IND=$(curl -sS -X POST "$BOOKING/jobs" -H 'Content-Type: application/json' \
  -d '{"name":"timing-only","features":["timing"]}')
IND_ID=$(printf '%s' "$IND" | python3 -c 'import json,sys;print(json.load(sys.stdin)["job_id"])')
for _ in $(seq 1 40); do
  STATE=$(curl -sS "$BOOKING/jobs/$IND_ID" | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])')
  [ "$STATE" = "succeeded" ] || [ "$STATE" = "failed" ] && break
  sleep 0.25
done
curl -sS "$BOOKING/jobs/$IND_ID" | json_get '{status,result}'

curl -sS -X POST "$SYN/admin/fault" -H 'Content-Type: application/json' \
  -d '{"slow_response_ms":0}' >/dev/null

say "9. Lost-receipt drill: timing commits then never answers; seat recovered"
curl -sS -X POST "$TIM/admin/fault" -H 'Content-Type: application/json' \
  -d '{"drop_receipt_ms":8000}' | json_get .fault
LOST=$(curl -sS -X POST "$BOOKING/jobs" -H 'Content-Type: application/json' \
  -d '{"name":"lost-receipt","features":["synthesis","timing"]}')
LOST_ID=$(printf '%s' "$LOST" | python3 -c 'import json,sys;print(json.load(sys.stdin)["job_id"])')
for _ in $(seq 1 60); do
  STATE=$(curl -sS "$BOOKING/jobs/$LOST_ID" | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])')
  [ "$STATE" = "succeeded" ] || [ "$STATE" = "failed" ] && break
  sleep 0.25
done
curl -sS "$BOOKING/jobs/$LOST_ID" | json_get '{status,failure,result,cleanup:{ok:.cleanup.ok,remaining:.cleanup.remaining_after_recover}}'
curl -sS "$BOOKING/seats" | json_get '.services | to_entries[] | {feature: .key, occupied: .value.occupied}'

curl -sS -X POST "$TIM/admin/fault" -H 'Content-Type: application/json' \
  -d '{"drop_receipt_ms":0}' >/dev/null
say "done"
