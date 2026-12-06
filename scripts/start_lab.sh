#!/usr/bin/env bash
# Start the local platform by hand (dispatcher + 4 worker instances).
#
#   scripts/start_lab.sh            # fresh state in .run/
#   scripts/start_lab.sh --keep     # keep existing state (resume after restart)
#
# Then in another terminal:
#   python3 -m artifact_platform.cli status
#   python3 -m artifact_platform.cli accept eu-orders --fixture fixtures/jobs/eu-orders.json
#   python3 -m artifact_platform.cli release v2 --entrypoints eu-orders,us-orders --batch-size 2
#   python3 -m artifact_platform.cli cancel <job-id>   # cancel queued/generating/validating job
#
# Cancellation verification (self-contained, ~18s, own ports/state):
#   python3 scripts/cancel_drill.py
#
set -euo pipefail
cd "$(dirname "$0")/.."

CONFIG="${CONFIG:-config/local.json}"
RUN_DIR="${RUN_DIR:-.run}"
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

read -r API_PORT GEN_A GEN_B VAL_A VAL_B < <(python3 - "$CONFIG" <<'PY'
import json, sys
c = json.load(open(sys.argv[1]))
ports = {i["key"]: i["port"] for i in c["instances"]}
print(c["api_port"],
      ports["generator-a"], ports["generator-b"],
      ports["validator-a"], ports["validator-b"])
PY
)

PIDS=()
cleanup() {
  echo "stopping platform..."
  for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

python3 -m artifact_platform.worker_server --service generator --instance generator-a \
  --port "$GEN_A" --artifacts-dir "$RUN_DIR/artifacts" >> "$RUN_DIR/logs/generator-a.log" 2>&1 &
PIDS+=($!)
python3 -m artifact_platform.worker_server --service generator --instance generator-b \
  --port "$GEN_B" --artifacts-dir "$RUN_DIR/artifacts" >> "$RUN_DIR/logs/generator-b.log" 2>&1 &
PIDS+=($!)
python3 -m artifact_platform.worker_server --service validator --instance validator-a \
  --port "$VAL_A" --artifacts-dir "$RUN_DIR/artifacts" >> "$RUN_DIR/logs/validator-a.log" 2>&1 &
PIDS+=($!)
python3 -m artifact_platform.worker_server --service validator --instance validator-b \
  --port "$VAL_B" --artifacts-dir "$RUN_DIR/artifacts" >> "$RUN_DIR/logs/validator-b.log" 2>&1 &
PIDS+=($!)

sleep 0.5
python3 -m artifact_platform.dispatcher --config "$CONFIG" --db "$RUN_DIR/platform.db" \
  --api-port "$API_PORT" >> "$RUN_DIR/logs/dispatcher.log" 2>&1 &
PIDS+=($!)

echo "platform up: API on http://127.0.0.1:$API_PORT"
echo "instances: generator:$GEN_A,$GEN_B validator:$VAL_A,$VAL_B"
echo "logs in $RUN_DIR/logs. Press Ctrl-C to stop."
wait
