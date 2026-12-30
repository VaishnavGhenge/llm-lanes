#!/usr/bin/env bash
# Restarts a single gateway while 60 people a second ask questions. Answers take 4.3 seconds.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=loadtest/out/restart
rm -rf "$OUT"
mkdir -p "$OUT"
ulimit -n 20000

# run NAME PORT SIGNAL; uses PORT and PORT+1.
run() (
  trap 'kill $(jobs -p) 2>/dev/null; wait 2>/dev/null' EXIT
  name=$1 port=$2 target="http://127.0.0.1:$(($2 + 1))"
  cat > "$OUT/$name.yaml" <<YAML
providers: { sim: { base_url: "http://127.0.0.1:$port/v1" } }
routes: { demo: { try: [{ provider: sim, model: demo }] } }
YAML
  gateway() {
    GATEWAY_CONFIG="$OUT/$name.yaml" .venv/bin/uvicorn --factory gateway.app:create_app \
      --port $((port + 1)) --log-level error --no-access-log 2>> "$OUT/$name.log" &
    gateway_pid=$!
  }
  CHUNKS=100 .venv/bin/uvicorn simprovider.app:app --port "$port" --log-level error --no-access-log &
  gateway
  until curl -s -o /dev/null "$target"; do sleep 0.2; done
  until curl -s -o /dev/null "http://127.0.0.1:$port/stats"; do sleep 0.2; done

  TARGET=$target k6 run -q --summary-export "$OUT/$name.json" loadtest/restart.js > /dev/null 2>&1 &
  k6_pid=$!
  sleep 8
  if [ -n "$3" ]; then
    kill "-$3" "$gateway_pid"
    wait "$gateway_pid" 2>/dev/null || true
    gateway
  fi
  wait "$k6_pid" || true
  curl -s "http://127.0.0.1:$port/stats" > "$OUT/$name.stats"
)

run no-restart 9700 "" &
run crash 9702 KILL &
run polite 9704 TERM &
wait
python3 loadtest/restart_table.py "$OUT" no-restart crash polite
