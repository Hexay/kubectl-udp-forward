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
  # wait, so a relay pod is deleted before the script (and its job) ends
  [[ -n ${fwd:-} ]] && { kill "$fwd" 2>/dev/null; wait "$fwd" 2>/dev/null; } || true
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
python3 "$here/e2e/targets_check.py" 15302
python3 "$here/e2e/dns_check.py" 15303 "host target"
python3 -c 'import socket; socket.socket(socket.AF_INET, socket.SOCK_DGRAM).sendto(b"x", ("127.0.0.1", 15304))'
for _ in $(seq 50); do grep -q "nothing is listening on 127.0.0.1:5999/udp" "$log" && break; sleep 0.1; done
grep -q "nothing is listening on 127.0.0.1:5999/udp" "$log" || { echo "FAIL: no warning for a closed UDP port"; exit 1; }
echo "PASS unreachable: closed UDP port reported"
stop_forward

# a relay pod reaches a runtime-agnostic target by pod IP and is removed on exit
relay_pods() { kubectl -n kube-system get pods -l e2e=patched --no-headers 2>/dev/null | wc -l; }
# the cluster persists, so earlier runs may have injected into these pods
dns_injected() { kubectl -n kube-system get pods -l k8s-app=kube-dns -o jsonpath='{.items[*].spec.ephemeralContainers[*].name}' | wc -w; }
injected_before=$(dns_injected)
kubectl -n kube-system delete pod -l e2e=patched --wait=true >/dev/null 2>&1 || true
start_forward "$log" --relay-pod --relay-pod-patch '{"metadata":{"labels":{"e2e":"patched"}}}' \
  -n kube-system svc/kube-dns 15306:dns 15306:dns-tcp/tcp --image "$image" -V
python3 "$here/e2e/dns_check.py" 15306 "relay pod"
[[ $(relay_pods) == 1 ]] || { echo "FAIL: expected one patched relay pod, found $(relay_pods)"; exit 1; }
[[ $(dns_injected) == "$injected_before" ]] || { echo "FAIL: --relay-pod injected into the target"; exit 1; }
# a relay pod that dies is replaced; its container outlives the API object
# by a few seconds, so wait for the successor rather than for an outage
relay_name() { kubectl -n kube-system get pods -l e2e=patched -o jsonpath='{.items[*].metadata.name}'; }
old=$(relay_name)
kubectl -n kube-system delete pod "$old" --wait=true >/dev/null
for _ in $(seq 120); do new=$(relay_name); [[ -n $new && $new != "$old" ]] && break; sleep 0.5; done
[[ -n $new && $new != "$old" ]] || { echo "FAIL: relay pod was not replaced"; exit 1; }
for _ in $(seq 6); do python3 "$here/e2e/dns_check.py" 15306 "relay pod replaced" udp 2>/dev/null && break; done
python3 "$here/e2e/dns_check.py" 15306 "relay pod replaced"
stop_forward
for _ in $(seq 100); do [[ $(relay_pods) == 0 ]] && break; sleep 0.1; done
[[ $(relay_pods) == 0 ]] || { echo "FAIL: relay pod left behind"; exit 1; }
echo "PASS relay pod: patched, target untouched, deleted on exit"

targets=$(mktemp)
printf '%s\n' "# two targets in two namespaces" "-n $ns pod/echo 15307:echo" "" "-n kube-system svc/kube-dns 15308:dns" >"$targets"
start_forward "$log" -f "$targets" --image "$image" -V
for _ in $(seq 100); do grep -q ":15308 ->" "$log" && break; sleep 0.1; done
python3 "$here/e2e/client.py" 15307 | head -1
python3 "$here/e2e/dns_check.py" 15308 "targets file" udp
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
stop_forward

# the same rollout through a relay pod, which re-aims at the new pod's IP
kubectl -n "$ns" rollout status deploy/echo-deploy --timeout=180s >/dev/null
start_forward "$log" --relay-pod -n "$ns" deploy/echo-deploy 15309:5300 --image "$image" -V
python3 "$here/e2e/follow_check.py" 15309 "$log" 180 &
check=$!
sleep 1
kubectl -n "$ns" rollout restart deploy/echo-deploy >/dev/null
wait "$check"
echo "PASS: all e2e checks"
