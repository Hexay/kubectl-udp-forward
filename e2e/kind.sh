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

start_forward "$log" -n "$ns" pod/echo 15302:5301/tcp 15303:kube-dns.kube-system:53 15303:kube-dns.kube-system:53/tcp 15304:5999 --image "$image" -V
python3 "$here/e2e/targets_check.py" 15302 15303
python3 -c 'import socket; socket.socket(socket.AF_INET, socket.SOCK_DGRAM).sendto(b"x", ("127.0.0.1", 15304))'
for _ in $(seq 50); do grep -q "nothing is listening on 127.0.0.1:5999/udp" "$log" && break; sleep 0.1; done
grep -q "nothing is listening on 127.0.0.1:5999/udp" "$log" || { echo "FAIL: no warning for a closed UDP port"; exit 1; }
echo "PASS unreachable: closed UDP port reported"
stop_forward

start_forward "$log" -n "$ns" deploy/echo-deploy 15301:5300 15305:5301/tcp --image "$image" -V
python3 "$here/e2e/follow_check.py" 15301 "$log" 180 &
check=$!
python3 "$here/e2e/follow_tcp_check.py" 15305 "$log" 180 &
tcp_check=$!
sleep 1
kubectl -n "$ns" rollout restart deploy/echo-deploy >/dev/null
wait "$check"
wait "$tcp_check"
echo "PASS: all e2e checks"
