#!/usr/bin/env bash
# Compares ways of coping with a provider that accepts half of the traffic.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=loadtest/out/capacity
mkdir -p "$OUT"
ulimit -n 20000

serve() { uv run --no-sync uvicorn "$@" --log-level error --no-access-log & }

# run NAME PORT POLICY COUNT_REJECTED [GATEWAY_MODEL]; the run uses PORT to PORT+2.
run() (
  trap 'kill $(jobs -p) 2>/dev/null; wait 2>/dev/null' EXIT
  name=$1 port=$2 target="http://127.0.0.1:$2" model=${5:-}
  CHUNKS=20 RATE_LIMIT=100 COUNT_REJECTED=$4 serve simprovider.app:app --port "$port"
  if [ -n "$model" ]; then
    CHUNKS=20 RATE_LIMIT=150 serve simprovider.app:app --port $((port + 1))
    sed "s/:9001/:$port/; s/:9002/:$((port + 1))/" gateway.yaml > "$OUT/$name.yaml"
    GATEWAY_CONFIG="$OUT/$name.yaml" serve --factory gateway.app:create_app --port $((port + 2))
    target="http://127.0.0.1:$((port + 2))"
  fi
  sleep 3
  POLICY=$3 TARGET=$target MODEL=$model k6 run -q --summary-export "$OUT/$name.json" loadtest/capacity.js > "$OUT/$name.log" 2>&1
  curl -s "http://127.0.0.1:$port/stats" > "$OUT/$name.stats"
)

# Providers differ on whether a refused call uses up the limit, so measure both.
for counted in 1 0; do
  run no-retry-$counted 9100 none $counted &
  run immediate-retry-$counted 9110 immediate $counted &
  run backoff-$counted 9120 backoff $counted &
  run gateway-wait-only-$counted 9130 none $counted demo-no-fallback &
  run gateway-fallback-$counted 9140 none $counted demo &
  wait
done

python3 - "$OUT" <<'PY'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
for counted, title in ((1, "refused calls count against the limit"), (0, "refused calls are free")):
    print(f"\n{title}\n{'policy':20}{'answered':>9}{'p50':>8}{'p95':>8}{'calls to A':>12}{'refused':>9}{'dropped':>9}")
    for name in ["no-retry", "immediate-retry", "backoff", "gateway-wait-only", "gateway-fallback"]:
        m = json.loads((out / f"{name}-{counted}.json").read_text())["metrics"]
        s = json.loads((out / f"{name}-{counted}.stats").read_text())
        a, t = m["answered"], m.get("ttft_ms", {})
        print(f"{name:20}{a['passes'] / (a['passes'] + a['fails']):>9.1%}{t.get('p(50)', 0):>6.0f}ms{t.get('p(95)', 0):>6.0f}ms"
              f"{s['accepted'] + s['rejected']:>12}{s['rejected']:>9}{m.get('dropped_iterations', {}).get('count', 0):>9}")
PY
