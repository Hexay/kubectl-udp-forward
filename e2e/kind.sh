#!/usr/bin/env bash
# End-to-end test on a throwaway kind cluster. Needs docker, kind, kubectl,
# go and python3. KEEP=1 leaves the cluster up.
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
cluster=udp-fwd-e2e
image=kubectl-udp-forward:e2e
ns=udpf-e2e
bin=$here/bin/kubectl-udp_forward
log=$(mktemp)

cleanup() {
  [[ -n ${fwd:-} ]] && kill "$fwd" 2>/dev/null || true
  [[ ${KEEP:-} == 1 ]] || kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
}
trap cleanup EXIT

kind get clusters | grep -qx "$cluster" ||
  kind create cluster --name "$cluster" --config "$here/e2e/kind-config.yaml" --wait 600s
kubectl config use-context "kind-$cluster" >/dev/null
docker build -q -t "$image" "$here" >/dev/null
kind load docker-image "$image" --name "$cluster"
(cd "$here" && go build -o "$bin" ./cmd/kubectl-udp_forward)

kubectl apply -f "$here/e2e/echo-pod.yaml" >/dev/null
kubectl -n "$ns" wait --for=condition=Ready pod/echo --timeout=180s >/dev/null
kubectl -n "$ns" rollout status deploy/echo-deploy --timeout=180s >/dev/null

forward() {
  local target=${1:-pod/echo} ports=${2:-15300:5300}
  "$bin" -n "$ns" "$target" "$ports" --image "$image" -V >"$log" 2>&1 &
  fwd=$!
  for _ in $(seq 60); do grep -q "Forwarding from" "$log" && return; sleep 1; done
  cat "$log"; echo "FAIL: forwarder did not start"; exit 1
}

forward
python3 "$here/e2e/client.py" 15300
kill "$fwd"; wait "$fwd" 2>/dev/null || true

forward
python3 "$here/e2e/client.py" 15300 | head -1
relays=$(kubectl -n "$ns" get pod echo -o jsonpath='{.spec.ephemeralContainers[*].name}' | wc -w)
[[ $relays == 1 ]] || { echo "FAIL: expected the second run to reuse the relay, found $relays"; exit 1; }
echo "PASS reuse: second run reused the running relay"
kill "$fwd"; wait "$fwd" 2>/dev/null || true

forward deploy/echo-deploy 15301:5300
python3 "$here/e2e/follow_check.py" 15301 60 &
check=$!
sleep 10
kubectl -n "$ns" rollout restart deploy/echo-deploy >/dev/null
kubectl -n "$ns" rollout status deploy/echo-deploy --timeout=180s >/dev/null
wait "$check" || { cat "$log"; exit 1; }
grep -q "Now forwarding to pod" "$log" || { cat "$log"; echo "FAIL follow: forwarder never switched pods"; exit 1; }
echo "PASS: all e2e checks"
