#!/usr/bin/env bash
# Shares one provider (50 requests a second) between live chats and batch jobs.
# Set BASELINE_SRC to the src folder of an older checkout to compare against it.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=loadtest/out/priorities
mkdir -p "$OUT"
ulimit -n 20000

serve() { uv run --no-sync uvicorn "$@" --log-level error --no-access-log & }

# run NAME PORT LIVE_RATE BATCH_RATE LIMITS QUEUE [BASELINE_SRC]
run() (
  trap 'kill $(jobs -p) 2>/dev/null; wait 2>/dev/null' EXIT
  name=$1 port=$2
  CHUNKS=20 RATE_LIMIT=100 serve simprovider.app:app --port "$port"
  {
    echo "providers: { sim: { base_url: 'http://127.0.0.1:$port/v1' $5 } }"
    [ -n "${7:-}" ] || echo "queue: $6"
    [ -n "${7:-}" ] && wait_batch="" || wait_batch="batch_max_wait_ms: 8000,"
    echo "routes: { demo: { $wait_batch max_wait_ms: 3000, try: [{ provider: sim, model: demo }] } }"
  } > "$OUT/$name.yaml"
  PYTHONPATH=${7:-} GATEWAY_CONFIG="$OUT/$name.yaml" serve --factory gateway.app:create_app --port $((port + 1))
  sleep 3
  TARGET="http://127.0.0.1:$((port + 1))" LIVE_RATE=$3 BATCH_RATE=$4 \
    k6 run -q --summary-export "$OUT/$name.json" loadtest/priorities.js > "$OUT/$name.log" 2>&1
  curl -s "http://127.0.0.1:$port/stats" > "$OUT/$name.stats"
)

LIMIT=", limits: { demo: { requests: 100, per_seconds: 2 } }"
compare() { # SCENARIO LIVE_RATE BATCH_RATE
  [ -z "${BASELINE_SRC:-}" ] || run "$1-baseline" 9200 "$2" "$3" "" "" "$BASELINE_SRC" &
  run "$1-limit-unknown" 9210 "$2" "$3" "" "{ batch_share: 0.1 }" &
  run "$1-live-always-first" 9220 "$2" "$3" "$LIMIT" "{ batch_share: 0 }" &
  run "$1-batch-share" 9230 "$2" "$3" "$LIMIT" "{ batch_share: 0.1 }" &
  wait
}
compare busy 30 40
compare overloaded 60 10

python3 - "$OUT" <<'PY'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
for scenario, title in (("busy", "30 live + 40 batch a second"), ("overloaded", "60 live + 10 batch a second")):
    print(f"\n{title}\n{'policy':20}{'live ok':>9}{'live p50':>10}{'live p95':>10}{'batch ok':>10}{'batch p50':>11}{'refused':>9}{'dropped':>9}")
    for name in ("baseline", "limit-unknown", "live-always-first", "batch-share"):
        path = out / f"{scenario}-{name}.json"
        if not path.exists():
            continue
        m = json.loads(path.read_text())["metrics"]
        s = json.loads(path.with_suffix(".stats").read_text())
        def rate(kind):
            r = m[f"{kind}_answered"]
            return r["passes"] / (r["passes"] + r["fails"])
        live, batch = m.get("interactive_ttft_ms", {}), m.get("batch_ttft_ms", {})
        print(f"{name:20}{rate('interactive'):>9.1%}{live.get('p(50)', 0):>8.0f}ms{live.get('p(95)', 0):>8.0f}ms"
              f"{rate('batch'):>10.1%}{batch.get('p(50)', 0):>9.0f}ms{s['rejected']:>9}{m.get('dropped_iterations', {}).get('count', 0):>9}")
PY
