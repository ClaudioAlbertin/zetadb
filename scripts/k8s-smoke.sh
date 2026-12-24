#!/usr/bin/env bash
# Smoke test of the Helm chart on a local Kubernetes cluster whose nodes
# see this machine's Docker images (OrbStack, Docker Desktop).
#
# Installs a three-node cluster in a throwaway namespace and runs the W7
# ledger workload against it while, one after another:
#   1. the StatefulSet restarts every pod (a rolling restart);
#   2. the pod leading range 1, which holds a keyspace, is deleted;
#   3. a pod loses its volume (its claim is deleted) and rejoins as a new
#      replica (R-REPL-4a);
#   4. the cluster grows from three nodes to four, and the new one takes
#      over replicas from the others.
# Passes if no request failed, the ledger still balances, and every
# disruption completed. Prints the slowest request. Cleans up on exit.
#
#   CONTEXT=orbstack scripts/k8s-smoke.sh
#
# Environment: CONTEXT (kubectl context, default orbstack), NS (namespace,
# default zeta-smoke), SKIP_BUILD=1 to reuse the zeta:smoke and
# zeta-bench:smoke images, KEEP=1 to leave the namespace for inspection.
set -euo pipefail
cd "$(dirname "$0")/.."
CONTEXT=${CONTEXT:-orbstack}
NS=${NS:-zeta-smoke}
DURATION=${DURATION:-600}

k() { kubectl --context "$CONTEXT" -n "$NS" "$@"; }
h() { helm --kube-context "$CONTEXT" -n "$NS" "$@"; }
# A pod's admin status page, through the API server's proxy.
status() { kubectl --context "$CONTEXT" get --raw "/api/v1/namespaces/$NS/pods/$1:8400/proxy/status"; }
t0=$(date +%s)
say() { echo "[+$(($(date +%s) - t0))s] $*"; }
fail() {
  say "FAIL: $*"
  k get pods -o wide || true
  for p in $(k get pods -l app.kubernetes.io/name=zeta -o name 2>/dev/null); do
    echo "--- $p"; k logs "$p" --tail=30 || true
  done
  exit 1
}

cleanup() {
  if [[ "${KEEP:-}" == 1 ]]; then
    say "keeping namespace $NS"
    return
  fi
  h uninstall zeta >/dev/null 2>&1 || true
  kubectl --context "$CONTEXT" delete namespace "$NS" --wait=true >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Wait until pod $1 exists, is Ready, and was created after time $2 (s).
wait_ready() {
  local pod=$1 after=${2:-0} limit=${3:-300} start=$(date +%s)
  while :; do
    local created ready
    created=$(k get pod "$pod" -o jsonpath='{.metadata.creationTimestamp}' 2>/dev/null || true)
    ready=$(k get pod "$pod" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
    if [[ -n "$created" && "$ready" == True ]]; then
      local c
      c=$(date -j -u -f '%Y-%m-%dT%H:%M:%SZ' "$created" +%s 2>/dev/null || date -u -d "$created" +%s)
      (( c >= after )) && return 0
    fi
    (( $(date +%s) - start > limit )) && fail "$pod not ready within ${limit}s"
    sleep 2
  done
}

bench_running() {
  [[ "$(k get pod zeta-bench -o jsonpath='{.status.phase}' 2>/dev/null)" == Running ]] ||
    fail "the load stopped early: $(k logs zeta-bench --tail=5 2>&1)"
}

if [[ "${SKIP_BUILD:-}" != 1 ]]; then
  say "building images"
  docker build -q -f deploy/Dockerfile -t zeta:smoke . >/dev/null
  docker build -q -f deploy/bench.Dockerfile -t zeta-bench:smoke . >/dev/null
fi

say "installing into namespace $NS"
kubectl --context "$CONTEXT" delete namespace "$NS" --wait=true >/dev/null 2>&1 || true
h install zeta deploy/helm/zeta --create-namespace \
  --set image.repository=zeta --set image.tag=smoke --set image.pullPolicy=Never \
  --set spread.zones=ScheduleAnyway --set spread.nodes=ScheduleAnyway \
  --set storage.size=1Gi --set ranges=2 --wait --timeout 5m >/dev/null
say "three nodes ready"

k run zeta-bench --image=zeta-bench:smoke --image-pull-policy=Never --restart=Never -- \
  --target zeta --url "zeta.$NS.svc:7400" --records 10000 --duration "$DURATION" \
  --warmup 2 --connections 16 --workload w7 --label smoke >/dev/null
for _ in $(seq 1 60); do
  [[ "$(k get pod zeta-bench -o jsonpath='{.status.phase}' 2>/dev/null)" == Running ]] && break
  sleep 1
done
sleep 20
bench_running

say "1. rolling restart"
k rollout restart statefulset zeta >/dev/null
k rollout status statefulset zeta --timeout=5m >/dev/null || fail "rolling restart"
say "   done"
sleep 10
bench_running

say "2. deleting the pod that leads range 1"
leader=$(status zeta-0 | awk '/^range  leader/ {t = 1; next} t && $1 == "1" {print $2; exit}')
[[ -n "$leader" && "$leader" != 0 ]] || fail "no leader of range 1 known"
victim=zeta-$(( (leader & 0xFFFF) - 1 ))
since=$(date +%s)
k delete pod "$victim" --wait=false >/dev/null
wait_ready "$victim" "$since"
say "   $victim ready again after $(($(date +%s) - since))s"
sleep 10
bench_running

say "3. zeta-2 loses its volume"
since=$(date +%s)
k delete pvc data-zeta-2 --wait=false >/dev/null
k delete pod zeta-2 --wait=false >/dev/null
# The StatefulSet may recreate the pod before the old claim is gone; such
# a pod waits on the deleted claim, and is deleted again until a new claim
# is made for it.
while :; do
  phase=$(k get pod zeta-2 -o jsonpath='{.status.phase}' 2>/dev/null || true)
  claim=$(k get pvc data-zeta-2 -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null || true)
  [[ "$phase" == Running ]] && break
  if [[ "$phase" == Pending && -n "$claim" ]]; then
    k delete pod zeta-2 --wait=false >/dev/null 2>&1 || true
  fi
  (( $(date +%s) - since > 300 )) && fail "zeta-2 did not come back"
  sleep 3
done
wait_ready zeta-2 "$since"
replica=$(status zeta-2 | sed -n '1s/.*replica \([0-9]*\).*/\1/p')
[[ -n "$replica" && "$replica" != 3 ]] || fail "zeta-2 came back as replica '$replica', not a new one"
say "   zeta-2 ready as replica $replica after $(($(date +%s) - since))s"
sleep 10
bench_running

say "4. growing to four nodes"
since=$(date +%s)
h upgrade zeta deploy/helm/zeta --reuse-values --set replicas=4 --wait --timeout 10m >/dev/null ||
  fail "growing the cluster"
k rollout status statefulset zeta --timeout=5m >/dev/null || fail "rollout after growing"
# Three replicas of each of the two ranges, on all four nodes.
placed() {
  k exec zeta-0 -- zeta nodes 2>/dev/null |
    awk 'NR > 1 && $5 == "member" {n++; r += $4; e += $4 == 0} END {print n + 0, r + 0, e + 0}'
}
for _ in $(seq 1 120); do
  [[ "$(placed)" == "4 6 0" ]] && break
  sleep 1
done
[[ "$(placed)" == "4 6 0" ]] || fail "replicas do not spread: $(k exec zeta-0 -- zeta nodes)"
say "   ready, with replicas on every node, after $(($(date +%s) - since))s"
bench_running

say "waiting for the load to finish"
for _ in $(seq 1 "$DURATION"); do
  phase=$(k get pod zeta-bench -o jsonpath='{.status.phase}')
  [[ "$phase" == Succeeded || "$phase" == Failed ]] && break
  sleep 5
done
out=$(k logs zeta-bench)
echo "$out" | tail -3
[[ "$phase" == Succeeded ]] || fail "the load ended $phase"
echo "$out" | grep -q 'errors 0$' || fail "some requests failed"
echo "$out" | grep -q 'as they should' || fail "the ledger does not balance"
say "PASS: slowest request $(echo "$out" | grep -o 'max *[0-9.]*ms' | tail -1)"
