#!/usr/bin/env bash
# Updates two gateways in Kubernetes while people read answers. Takes about a minute.
# Needs kind and kubectl. It makes its own cluster and leaves your kubectl settings alone.
# Remove the cluster with: kind delete cluster --name llm-lanes
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=loadtest/out/rollout
rm -rf "$OUT"
mkdir -p "$OUT"
export KUBECONFIG=loadtest/out/kubeconfig
kind get clusters 2> /dev/null | grep -qx llm-lanes || kind create cluster --name llm-lanes --wait 90s
kind export kubeconfig --name llm-lanes 2> /dev/null
docker build -q -t llm-lanes:dev . > /dev/null
kind load docker-image llm-lanes:dev --name llm-lanes 2> /dev/null

# manifests NAME CHUNKS: deploy/gateway.yaml, without the settings that NAME leaves out.
manifests() {
  uv run --no-sync python - "$1" "$2" <<'PY'
import sys, yaml
name, chunks = sys.argv[1:]
config, deployment, service = yaml.safe_load_all(open("deploy/gateway.yaml"))
pod = deployment["spec"]["template"]["spec"]
gateway = pod["containers"][0]
if name in ("defaults", "ready-check"):
    gateway["args"] = gateway["args"][: gateway["args"].index("--timeout-lame-duck")]
if name == "defaults":
    del gateway["readinessProbe"]
if name == "long-default":
    del pod["terminationGracePeriodSeconds"]
simulator, address = yaml.safe_load_all(open("loadtest/simulator.yaml"))
simulator["spec"]["template"]["spec"]["containers"][0]["env"][0]["value"] = chunks
print(yaml.dump_all([config, deployment, service, simulator, address]))
PY
}

# Stops the gateways at once. Deleting only the namespace would wait for their polite stop.
clean() {
  kubectl -n "$1" delete deployments --all > /dev/null 2>&1
  kubectl -n "$1" delete pods --all --now > /dev/null 2>&1
  kubectl delete namespace "$1" --ignore-not-found > /dev/null 2>&1
}

# run NAME CHUNKS PEOPLE_PER_SECOND SECONDS
run() (
  name=$1 kube="kubectl -n $1"
  clean "$name" || true
  kubectl create namespace "$name" > /dev/null
  manifests "$name" "$2" | $kube apply -f - > /dev/null
  $kube rollout status deployment/simulator deployment/gateway --timeout 60s > /dev/null
  sleep 3
  $kube exec -i deployment/simulator -- python - "$name" "$3" "$4" < loadtest/ask.py > "$OUT/$name.txt" &
  sleep 5
  $kube rollout restart deployment/gateway > /dev/null
  wait $!
  clean "$name" || true
)

# Answers take 4.3 seconds in the first three, and 40 seconds in the last two.
pids=()
run defaults 100 60 16 & pids+=($!)
run ready-check 100 60 16 & pids+=($!)
run doors-open 100 60 16 & pids+=($!)
run long-default 1000 5 4 & pids+=($!)
run long-patient 1000 5 4 & pids+=($!)
for pid in "${pids[@]}"; do wait "$pid"; done
printf '%-14s%7s%10s%9s%13s\n' setup asked answered "cut off" "turned away"
cat "$OUT"/{defaults,ready-check,doors-open,long-default,long-patient}.txt
