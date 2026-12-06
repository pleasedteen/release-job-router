#!/usr/bin/env bash
# Start the HIGH-AVAILABILITY local lab by hand:
#   4 shared worker instances (2 generator + 2 validator)
#   + TWO dispatcher processes (ha-a on :9300, ha-b on :9301)
#     sharing one SQLite database and the same worker instances.
#
#   scripts/start_ha.sh                 # fresh state under $RUN_DIR (default /tmp)
#   RUN_DIR=.run-ha scripts/start_ha.sh   # keep state under the repo
#
# Then in another terminal:
#   python3 -m artifact_platform.cli --port 9300 status
#   python3 -m artifact_platform.cli --port 9301 status
#   python3 -m artifact_platform.cli --port 9300 accept eu-orders \
#       --payload '{"case":"manual-ha"}'
#
# The automated verification is:  python3 scripts/ha_drill.py   (~32 s, < 80 s)
#
# Note: the default RUN_DIR is on the native filesystem ($TMPDIR) because the
# /workspace host mount in this lab uses a 'fakeowner' mount whose locking is
# unreliable for two processes writing SQLite/WAL concurrently.
set -euo pipefail
cd "$(dirname "$0")/.."

CONFIG="${CONFIG:-config/ha.json}"
RUN_DIR="${RUN_DIR:-/tmp/artifact-platform-ha-lab}"
KEEP=0
for arg in "$@"; do
  case "$arg" in
    --keep) KEEP=1 ;;
    *) echo "unknown arg: $arg" >&2; exit 2 ;;
  esac
done

mkdir -p "$RUN_DIR/logs" "$RUN_DIR/artifacts"
if [[ "$KEEP" -eq 0 ]]; then
  rm -f "$RUN_DIR"/platform.db "$RUN_DIR"/platform.db-wal "$RUN_DIR"/platform.db-shm
  rm -f "$RUN_DIR"/artifacts/*.json
fi

read -r API_A API_B GEN_A GEN_B VAL_A VAL_B < <(python3 - "$CONFIG" <<'PY'
import json, sys
c = json.load(open(sys.argv[1]))
ports = {i["key"]: i["port"] for i in c["instances"]}
dp = c.get("dispatcher_ports", {"ha-a": c["api_port"], "ha-b": c["api_port"] + 1})
print(dp["ha-a"], dp["ha-b"],
      ports["generator-a"], ports["generator-b"],
      ports["validator-a"], ports["validator-b"])
PY
)

PIDS=()
CLEANED=0
cleanup() {
  if [[ "$CLEANED" -eq 1 ]]; then return; fi
  CLEANED=1
  echo "stopping HA platform..."
  for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_http() { # url timeout_seconds
  local url="$1"
  local timeout_s="${2:-20}"
  local deadline=$((SECONDS + timeout_s))
  until python3 - "$url" <<'PY' >/dev/null 2>&1
import sys, urllib.request
with urllib.request.urlopen(sys.argv[1], timeout=2) as r:
    raise SystemExit(0 if r.status == 200 else 1)
PY
  do
    if (( SECONDS >= deadline )); then
      echo "timed out waiting for $url" >&2
      return 1
    fi
    sleep 0.2
  done
}

start_worker() { # key service port
  local key="$1" service="$2" port="$3"
  python3 -m artifact_platform.worker_server --service "$service" --instance "$key" \
    --port "$port" --artifacts-dir "$RUN_DIR/artifacts" \
    --reload-seconds "${RELOAD_SECONDS:-0.15}" \
    >> "$RUN_DIR/logs/$key.log" 2>&1 &
  PIDS+=($!)
}

start_worker generator-a generator "$GEN_A"
start_worker generator-b generator "$GEN_B"
start_worker validator-a validator "$VAL_A"
start_worker validator-b validator "$VAL_B"
for p in "$GEN_A" "$GEN_B" "$VAL_A" "$VAL_B"; do
  wait_http "http://127.0.0.1:$p/health"
done

# Start the two schedulers SEQUENTIALLY and wait for each API before starting
# the next: both initialise the same SQLite file, and ordering avoids a
# first-use WAL lock race.
python3 -m artifact_platform.dispatcher --config "$CONFIG" --db "$RUN_DIR/platform.db" \
  --name ha-a --api-port "$API_A" --threads "${DISPATCHER_THREADS:-2}" \
  >> "$RUN_DIR/logs/dispatcher-ha-a.log" 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$API_A/health"

python3 -m artifact_platform.dispatcher --config "$CONFIG" --db "$RUN_DIR/platform.db" \
  --name ha-b --api-port "$API_B" --threads "${DISPATCHER_THREADS:-2}" \
  >> "$RUN_DIR/logs/dispatcher-ha-b.log" 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$API_B/health"

echo "HA platform up:"
echo "  dispatchers : ha-a http://127.0.0.1:$API_A  ha-b http://127.0.0.1:$API_B"
echo "  generators  : $GEN_A,$GEN_B   validators: $VAL_A,$VAL_B"
echo "  state/logs  : $RUN_DIR"
echo "  verify now  : python3 scripts/ha_drill.py"
echo "Press Ctrl-C to stop."
wait
