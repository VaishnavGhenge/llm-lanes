#!/usr/bin/env bash
# Compares ways to keep a record of every answer while the database or a process is in trouble.
# Needs "docker compose up -d postgres kafka". It starts a second Kafka to stop for 8 seconds.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=loadtest/out/records
rm -rf "$OUT"
mkdir -p "$OUT"
ulimit -n 20000
export KAFKA_SERVERS=127.0.0.1:9392
STOPS=llm-lanes-kafka-stops
STAMP=$(date +%s)

sql() { docker exec llm-lanes-postgres psql -qtAU llm_lanes -d "$1" -c "$2"; }
quiet() { "$@" > /dev/null 2>&1; }

# run NAME PORT WAY [TROUBLE...]; WAY is none, direct, memory or kafka. Uses PORT and PORT+1.
run() (
  trap 'kill $(jobs -p) 2>/dev/null; wait 2>/dev/null' EXIT
  name=$1 port=$2 way=$3 trouble=" ${*:4} " db="records_${1//-/_}" app="gateway.app:create_app"
  target="http://127.0.0.1:$((port + 1))"
  sql llm_lanes "DROP DATABASE IF EXISTS $db WITH (FORCE)" 2>/dev/null
  sql llm_lanes "CREATE DATABASE $db"
  export DATABASE_URL="postgresql://llm_lanes@127.0.0.1:5499/$db" KAFKA_TOPIC="usage-$name-$STAMP"
  cat > "$OUT/$name.yaml" <<YAML
providers: { sim: { base_url: "http://127.0.0.1:$port/v1", prices: { demo: { input_per_million: 2.5, output_per_million: 10 } } } }
routes: { demo: { try: [{ provider: sim, model: demo }] } }
YAML
  case $way in
    direct) app="loadtest.direct:app" ;;
    memory) echo "records: { to: postgres, address_env: DATABASE_URL }" >> "$OUT/$name.yaml" ;;
    kafka) echo "records: { to: kafka, address_env: KAFKA_SERVERS, topic: $KAFKA_TOPIC }" >> "$OUT/$name.yaml" ;;
  esac
  gateway() {
    GATEWAY_CONFIG="$OUT/$name.yaml" .venv/bin/uvicorn --factory "$app" --port $((port + 1)) \
      --log-level error --no-access-log 2>> "$OUT/$name.gateway.log" &
    gateway_pid=$!
  }
  billing() { .venv/bin/python -m billing 2>> "$OUT/$name.billing.log" & billing_pid=$!; }

  CHUNKS=20 .venv/bin/uvicorn simprovider.app:app --port "$port" --log-level error --no-access-log &
  gateway
  if [ "$way" = kafka ]; then billing; fi
  for _ in $(seq 100); do
    quiet curl -sf "$target/v1/chat/completions" -d '{"model":"demo","stream":true}' && break
    sleep 0.2
  done
  if [ "$way" != none ]; then
    for _ in $(seq 60); do
      [ "$(sql "$db" 'SELECT count(*) FROM usage_records' 2>/dev/null)" = 1 ] && break
      sleep 0.3
    done
  fi

  TARGET=$target k6 run -q --summary-export "$OUT/$name.json" loadtest/records.js > "$OUT/$name.log" 2>&1 &
  k6_pid=$!
  sleep 4
  if [[ $trouble == *" lock "* ]]; then
    sql "$db" 'BEGIN; LOCK TABLE usage_records; SELECT pg_sleep(8); COMMIT' > /dev/null &
  fi
  if [[ $trouble == *" kafka-stops "* ]]; then
    quiet docker stop -t 2 $STOPS
    sleep 6
    quiet docker start $STOPS
  fi
  if [[ $trouble == *" gateway-dies "* ]]; then
    sleep 5
    kill -9 "$gateway_pid"
    gateway
  fi
  if [[ $trouble == *" billing-dies "* ]]; then
    for _ in 1 2 3; do sleep 2; kill -9 "$billing_pid"; billing; done
  fi
  wait "$k6_pid" || true

  curl -s "http://127.0.0.1:$port/stats" > "$OUT/$name.stats"
  finished=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['completed'])" "$OUT/$name.stats")
  rows=0
  if [ "$way" != none ]; then
    for _ in $(seq 60); do
      rows=$(sql "$db" 'SELECT count(*) FROM usage_records WHERE complete')
      [ "$rows" -ge "$finished" ] && break
      sleep 0.5
    done
    sleep 1
    rows=$(sql "$db" 'SELECT count(*) FROM usage_records WHERE complete')
  fi
  echo "$rows" > "$OUT/$name.rows"
)

# The same settings as compose.yaml, on another port.
second_kafka() {
  docker rm -f $STOPS > /dev/null 2>&1 || true
  docker inspect llm-lanes-kafka --format '{{range .Config.Env}}{{println .}}{{end}}' |
    grep ^KAFKA_ | sed 's/9392/9393/g' > "$OUT/kafka.env"
  docker run -d --name $STOPS --env-file "$OUT/kafka.env" -p 127.0.0.1:9393:9393 \
    "$(docker inspect llm-lanes-kafka --format '{{.Config.Image}}')" > /dev/null
}
second_kafka

run calm-none 9600 none &
run calm-direct 9602 direct &
run calm-memory 9604 memory &
run calm-kafka 9606 kafka &
wait

run lock-direct 9608 direct lock &
run lock-memory 9610 memory lock &
run lock-kafka 9612 kafka lock &
run crash-direct 9620 direct lock gateway-dies &
run crash-memory 9622 memory lock gateway-dies &
run crash-kafka 9624 kafka lock gateway-dies &
run billing-dies 9626 kafka billing-dies &
KAFKA_SERVERS=127.0.0.1:9393 run kafka-stops 9630 kafka kafka-stops &
wait
docker rm -f $STOPS > /dev/null

python3 - "$OUT" <<'PY'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
print(f"{'run':14}{'answered':>9}{'first p50':>11}{'first p99':>11}{'whole p50':>11}{'whole p99':>11}{'finished':>10}{'in books':>10}{'missing':>9}{'cut off':>9}")
for name in ("calm-none", "calm-direct", "calm-memory", "calm-kafka", "lock-direct", "lock-memory", "lock-kafka",
             "crash-direct", "crash-memory", "crash-kafka", "billing-dies", "kafka-stops"):
    m = json.loads((out / f"{name}.json").read_text())["metrics"]
    s = json.loads((out / f"{name}.stats").read_text())
    rows = int((out / f"{name}.rows").read_text())
    a, first, whole = m["answered"], m["first_token_ms"], m["whole_answer_ms"]
    print(f"{name:14}{a['passes'] / (a['passes'] + a['fails']):>9.1%}{first['p(50)']:>9.0f}ms{first['p(99)']:>9.0f}ms"
          f"{whole['p(50)']:>9.0f}ms{whole['p(99)']:>9.0f}ms{s['completed']:>10}{rows:>10}{s['completed'] - rows:>9}{s['accepted'] - s['completed']:>9}")
PY
