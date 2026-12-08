#!/usr/bin/env bash
# End-to-end test on kind. Needs docker, kind, kubectl, go and python3.
# The cluster persists between runs; CLEAN=1 deletes it after.
set -euo pipefail
source "$(dirname "$0")/lib.sh"
cluster=udpf-dev
ns=udpf-e2e
log=$(mktemp)

cleanup() {
  local rc=$?
  ((rc)) && { echo "FAIL: exit $rc; forwarder log, without session churn:"; grep -v "udp session" "$log" | tail -n 30; }
  [[ -n ${fwd:-} ]] && kill "$fwd" 2>/dev/null || true
  [[ ${CLEAN:-} == 1 ]] && delete_cluster "$cluster"
  true
}
trap cleanup EXIT

timed cluster ensure_cluster "$cluster"
image=$(timed "build+load relay" load_image "$cluster" udp-forward-relay ./cmd/udp-forward-relay)
timed "build plugin" build_plugin
timed "echo pods" bash -c "kubectl apply -f '$here/e2e/echo-pod.yaml' >/dev/null &&
  kubectl -n $ns wait --for=condition=Ready pod/echo --timeout=180s >/dev/null &&
  kubectl -n $ns rollout status deploy/echo-deploy --timeout=180s >/dev/null"

stop_forward() { kill "$fwd"; wait "$fwd" 2>/dev/null || true; }
relays() { kubectl -n "$ns" get pod echo -o jsonpath='{.spec.ephemeralContainers[*].name}' | wc -w; }

timed "forward up" start_forward "$log" -n "$ns" pod/echo 15300:5300 --image "$image" -V
python3 "$here/e2e/client.py" 15300
stop_forward

before=$(relays)
start_forward "$log" -n "$ns" pod/echo 15300:5300 --image "$image" -V
python3 "$here/e2e/client.py" 15300 | head -1
[[ $(relays) == "$before" ]] || { echo "FAIL: second run injected a relay instead of reusing the running one"; exit 1; }
echo "PASS reuse: second run reused the running relay"
stop_forward

start_forward "$log" -n "$ns" deploy/echo-deploy 15301:5300 --image "$image" -V
python3 "$here/e2e/follow_check.py" 15301 "$log" 180 &
check=$!
sleep 1
kubectl -n "$ns" rollout restart deploy/echo-deploy >/dev/null
wait "$check"
echo "PASS: all e2e checks"
