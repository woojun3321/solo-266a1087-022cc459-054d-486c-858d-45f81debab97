#!/usr/bin/env bash
# SIGTERM restart drill for the booking service (Docker Compose).
#
# Demonstrates the fixed shutdown flow end to end:
#   * two jobs coexist when the booking is restarted:
#       - A: a long-running synthesis build (stopped + exit-confirmed, then
#            its seat is returned first);
#       - B: a timing-only job whose acquire receipt is lost and whose return
#            path is slowed, so it is still recovering/verifying when SIGTERM
#            arrives (its holder's seat is still reclaimed before exit);
#   * only the booking service is restarted (`docker compose restart booking`);
#     the two license services keep their in-memory leases;
#   * seats are shown through the existing HTTP API before, during and after
#     the restart; a new job after the restart acquires the returned seats.
#
# Assumes the stack is already built and healthy:
#   docker compose up --build -d
#
# The restart command can be overridden for a non-Docker local run:
#   BOOKING_RESTART_CMD='/path/to/restart_local_booking.sh' ./examples/demo_restart.sh
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BOOKING=${BOOKING:-http://127.0.0.1:9200}
SYN=${SYN:-http://127.0.0.1:9101}
TIM=${TIM:-http://127.0.0.1:9102}
COMPOSE_BIN=${COMPOSE_BIN:-docker compose}
JQ_BIN=$(command -v jq || true)

say() { printf '\n================ %s ================\n' "$*"; }

json_pretty() {
  if [ -n "$JQ_BIN" ]; then "$JQ_BIN" .; else cat; fi
}

# Compact one-line seat occupancy straight from a license service.
seat_brief() {
  local url=$1
  curl -sS --max-time 3 "$url/seats" | python3 -c '
import json, sys
d = json.load(sys.stdin)
occ = d.get("occupied")
avail = d.get("available")
holders = [s.get("holder_id", "?") for s in d.get("seats", [])]
print("occupied=%s available=%s holders=%s" % (occ, avail, holders))'
}

wait_booking_healthy() {
  local deadline=$((SECONDS + 60))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if curl -sS --max-time 2 "$BOOKING/healthz" 2>/dev/null | grep -q '"status":"ok"'; then
      return 0
    fi
    sleep 0.5
  done
  echo "booking did not become healthy at $BOOKING" >&2
  return 1
}

wait_job_terminal() {
  local job_id=$1 timeout=${2:-40} state
  local deadline=$((SECONDS + timeout))
  while [ "$SECONDS" -lt "$deadline" ]; do
    state=$(curl -sS --max-time 3 "$BOOKING/jobs/$job_id" \
      | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')
    case "$state" in
      succeeded|failed|cancelled) echo "$state"; return 0 ;;
    esac
    sleep 0.25
  done
  echo "timeout waiting for job $job_id" >&2
  return 1
}

restart_booking() {
  if [ -n "${BOOKING_RESTART_CMD:-}" ]; then
    echo "restarting booking via BOOKING_RESTART_CMD: $BOOKING_RESTART_CMD"
    bash -c "$BOOKING_RESTART_CMD"
  else
    echo "restarting only the booking service with: $COMPOSE_BIN restart booking"
    ( cd "$ROOT_DIR" && $COMPOSE_BIN restart booking )
  fi
}

say "0. Preflight: booking health and the two license services"
curl -sS --max-time 5 "$BOOKING/healthz" | json_pretty
wait_booking_healthy

say "1. Seats BEFORE the drill (both should be empty)"
curl -sS "$BOOKING/seats" | json_pretty

say "2. Inject a lost receipt + slow return path on the TIMING license service"
# drop_receipt: timing commits the seat but the acquire reply is lost.
# cleanup_delay: release/recover/audit answers are delayed 2.5s, widening the
# window where job B is still returning/verifying at SIGTERM.
curl -sS -X POST "$TIM/admin/fault" -H 'Content-Type: application/json' \
  -d '{"slow_response_ms":0,"drop_receipt_ms":8000,"cleanup_delay_ms":2500}' \
  | json_pretty

say "3. Submit job A: a LONG synthesis-only build (build_seconds=20)"
A_JSON=$(curl -sS -X POST "$BOOKING/jobs" -H 'Content-Type: application/json' \
  -d '{"name":"restart-drill-A-running-build","features":["synthesis"],"build_seconds":20}')
echo "$A_JSON" | json_pretty
A_ID=$(printf '%s' "$A_JSON" | python3 -c 'import json,sys;print(json.load(sys.stdin)["job_id"])')
echo "A job id: $A_ID"

# Wait until A is actually building and holding the synthesis seat.
for _ in $(seq 1 40); do
  A_STATE=$(curl -sS "$BOOKING/jobs/$A_ID" | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])')
  [ "$A_STATE" = "building" ] && break
  sleep 0.25
done
echo "A state: $A_STATE"
sleep 0.5

say "4. Submit job B: timing-only with a lost receipt (never starts a build)"
B_JSON=$(curl -sS -X POST "$BOOKING/jobs" -H 'Content-Type: application/json' \
  -d '{"name":"restart-drill-B-lost-receipt","features":["timing"]}')
echo "$B_JSON" | json_pretty
B_ID=$(printf '%s' "$B_JSON" | python3 -c 'import json,sys;print(json.load(sys.stdin)["job_id"])')
echo "B job id: $B_ID"

# The acquire client times out after LICENSE_TIMEOUT_SECONDS (5s in Compose),
# then B enters the cleaning/return phase.  Wait for that phase so SIGTERM
# lands while B's holder sweep is running.
echo "waiting for B to enter cleaning ..."
B_PHASE=""
for _ in $(seq 1 80); do
  B_PHASE=$(curl -sS "$BOOKING/jobs/$B_ID" | python3 -c 'import json,sys;print(json.load(sys.stdin)["status"])')
  [ "$B_PHASE" = "cleaning" ] && break
  [ "$B_PHASE" = "failed" ] && { echo "B already failed before restart (unexpected)"; break; }
  sleep 0.25
done
echo "B state at restart time: $B_PHASE"

say "5. Seats BEFORE the SIGTERM restart (A holds synthesis; B's committed timing seat is under B)"
echo -n "synthesis via license API: "; seat_brief "$SYN"
echo -n "timing     via license API: "; seat_brief "$TIM"
curl -sS "$BOOKING/seats" | json_pretty

say "6. SIGTERM-restart the BOOKING only; sample license seats while the drain runs"
restart_booking &
RESTART_PID=$!

# Sample the license services directly: the booking API is briefly down while
# its listener is closing and the lifespan drain is running.
for i in $(seq 1 40); do
  SYN_LINE=$(seat_brief "$SYN" || echo "unreachable")
  TIM_LINE=$(seat_brief "$TIM" || echo "unreachable")
  printf '  drain sample %02d  synthesis[%s]  timing[%s]\n' "$i" "$SYN_LINE" "$TIM_LINE"
  if ! kill -0 "$RESTART_PID" 2>/dev/null; then
    # Restart command returned; keep sampling a little for the drain tail.
    [ "$i" -ge 6 ] && break
  fi
  sleep 0.5
done
wait "$RESTART_PID" || echo "restart command returned non-zero (see above)"

say "7. Wait for the replacement booking process to become healthy"
wait_booking_healthy
echo "booking is healthy again at $BOOKING"

say "8. Seats AFTER the booking-only restart: both must be empty"
curl -sS "$BOOKING/seats" | json_pretty
echo -n "direct synthesis audit for A: "
curl -sS "$SYN/leases?holder_id=$A_ID" | python3 -c 'import json,sys;print("count =", json.load(sys.stdin)["count"])'
echo -n "direct timing     audit for B: "
curl -sS "$TIM/leases?holder_id=$B_ID" | python3 -c 'import json,sys;print("count =", json.load(sys.stdin)["count"])'

say "9. Reset the fault injection on the timing license service"
curl -sS -X POST "$TIM/admin/fault" -H 'Content-Type: application/json' \
  -d '{"slow_response_ms":0,"drop_receipt_ms":0,"cleanup_delay_ms":0}' | json_pretty

say "10. Submit a NEW both-feature job C after the restart; it must succeed"
C_JSON=$(curl -sS -X POST "$BOOKING/jobs" -H 'Content-Type: application/json' \
  -d '{"name":"restart-drill-C-after-restart","features":["synthesis","timing"],"build_seconds":0.5}')
C_ID=$(printf '%s' "$C_JSON" | python3 -c 'import json,sys;print(json.load(sys.stdin)["job_id"])')
echo "C job id: $C_ID"
C_STATE=$(wait_job_terminal "$C_ID" 30)
echo "C final state: $C_STATE"
curl -sS "$BOOKING/jobs/$C_ID" \
  | python3 -c 'import json,sys; j=json.load(sys.stdin); print(json.dumps({"status":j["status"],"failure":j["failure"],"result":j["result"],"cleanup":{"ok":j["cleanup"]["ok"],"remaining_after_recover":j["cleanup"]["remaining_after_recover"],"verified_absent":j["cleanup"]["verified_absent"]}}, ensure_ascii=False, indent=2))' \
  | json_pretty
curl -sS "$BOOKING/seats" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("total_occupied =", d["total_occupied"])'

if [ -z "${BOOKING_RESTART_CMD:-}" ]; then
  say "11. Booking logs from the restarted container (drain evidence)"
  ( cd "$ROOT_DIR" && $COMPOSE_BIN logs --tail=60 booking ) | grep -E \
    'booking service (stopping|shutdown drain complete|stopped)|SIGTERM build process group|build exited after SIGTERM|shutdown seat audit|cleanup-sweep|Application shutdown' || true
fi

say "DONE: booking-only SIGTERM restart drill finished"
