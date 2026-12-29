#!/usr/bin/env bash
# Runs one or two gateways in front of one provider that accepts 50 requests a second.
# Needs Docker: "docker compose up -d redis", and it starts a second Redis to stop halfway.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=loadtest/out/replicas
mkdir -p "$OUT"
ulimit -n 20000

serve() { uv run --no-sync uvicorn "$@" --log-level error --no-access-log & }

# run NAME PORT GATEWAYS REQUESTS_PER_GATEWAY FIRST_SHARE [REDIS_URL]
run() (
  trap 'kill $(jobs -p) 2>/dev/null; wait 2>/dev/null' EXIT
  name=$1 port=$2 targets=""
  CHUNKS=20 RATE_LIMIT=100 serve simprovider.app:app --port "$port"
  cat > "$OUT/$name.yaml" <<YAML
providers: { sim: { base_url: "http://127.0.0.1:$port/v1", limits: { demo: { requests: $4, per_seconds: 2 } } } }
routes: { demo: { max_wait_ms: 3000, batch_max_wait_ms: 8000, try: [{ provider: sim, model: demo }] } }
YAML
  if [ -n "${6:-}" ]; then
    export REDIS_URL=$6
    echo "shared: { gateways: 2 }" >> "$OUT/$name.yaml"
  fi
  for i in $(seq 1 "$3"); do
    GATEWAY_CONFIG="$OUT/$name.yaml" serve --factory gateway.app:create_app --port $((port + i))
    targets="$targets${targets:+,}http://127.0.0.1:$((port + i))"
  done
  sleep 3
  TARGET=$targets FIRST_SHARE=$5 LIVE_RATE=30 BATCH_RATE=40 \
    k6 run -q --summary-export "$OUT/$name.json" loadtest/priorities.js > "$OUT/$name.log" 2>&1
  curl -s "http://127.0.0.1:$port/stats" > "$OUT/$name.stats"
)

run one 9400 1 100 1 &
run two-full-limit 9410 2 100 0.5 &
run two-half-limit 9420 2 50 0.5 &
run two-half-uneven 9430 2 50 0.8 &
wait

REDIS=redis://127.0.0.1:6399
docker run --rm -d --name llm-lanes-redis-stops -p 127.0.0.1:6398:6379 redis:7-alpine > /dev/null
run shared-even 9440 2 100 0.5 $REDIS/1 &
run shared-uneven 9450 2 100 0.8 $REDIS/2 &
run shared-by-kind 9460 2 100 by-kind $REDIS/3 &
run redis-stops 9470 2 100 0.5 redis://127.0.0.1:6398 &
sleep 18
docker stop -t 1 llm-lanes-redis-stops > /dev/null
wait

python3 - "$OUT" <<'PY'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
print(f"{'gateways':18}{'live ok':>9}{'live p50':>10}{'live p95':>10}{'batch ok':>10}{'accepted':>10}{'refused':>9}{'dropped':>9}")
for name in ("one", "two-full-limit", "two-half-limit", "two-half-uneven",
             "shared-even", "shared-uneven", "shared-by-kind", "redis-stops"):
    m = json.loads((out / f"{name}.json").read_text())["metrics"]
    s = json.loads((out / f"{name}.stats").read_text())
    def rate(kind):
        r = m[f"{kind}_answered"]
        return r["passes"] / (r["passes"] + r["fails"])
    live = m["interactive_ttft_ms"]
    print(f"{name:18}{rate('interactive'):>9.1%}{live['p(50)']:>8.0f}ms{live['p(95)']:>8.0f}ms{rate('batch'):>10.1%}"
          f"{s['accepted']:>10}{s['rejected']:>9}{m.get('dropped_iterations', {}).get('count', 0):>9}")
PY
