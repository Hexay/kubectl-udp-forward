#!/usr/bin/env bash
# Measures the reply gap across rolling restarts: ROUNDS (default 10) restarts
# of the echo deployment, each with a fresh forwarder. Needs the same tools as
# kind.sh and reuses its cluster. Forwarder logs of rounds that lost datagrams
# are kept under $OUT (default a temp dir).
set -euo pipefail
source "$(dirname "$0")/lib.sh"
cluster=udpf-dev
ns=udpf-e2e
rounds=${ROUNDS:-10}
out=${OUT:-$(mktemp -d)}
mkdir -p "$out"
trap '[[ -n ${fwd:-} ]] && kill "$fwd" 2>/dev/null || true' EXIT

ensure_cluster "$cluster"
image=$(load_image "$cluster" udp-forward-relay ./cmd/udp-forward-relay)
build_plugin
kubectl apply -f "$here/e2e/echo-pod.yaml" >/dev/null
kubectl -n "$ns" rollout status deploy/echo-deploy --timeout=180s >/dev/null

for i in $(seq "$rounds"); do
  log=$out/round-$i.log
  start_forward "$log" -n "$ns" deploy/echo-deploy 15301:5300 --image "$image" -V
  python3 "$here/e2e/follow_check.py" 15301 "$log" 120 >"$out/round-$i.txt" &
  check=$!
  sleep 1
  kubectl -n "$ns" rollout restart deploy/echo-deploy >/dev/null
  wait "$check" || true
  kill "$fwd"
  wait "$fwd" 2>/dev/null || true
  result=$(head -1 "$out/round-$i.txt")
  echo "round $i: $result"
  [[ $result =~ follow:\ ([0-9]+)/([0-9]+) && ${BASH_REMATCH[1]} == "${BASH_REMATCH[2]}" ]] && rm "$log"
  kubectl -n "$ns" rollout status deploy/echo-deploy --timeout=180s >/dev/null
  # let the replaced pod finish terminating so rounds do not overlap
  kubectl -n "$ns" wait --for=delete pod -l app=echo-deploy --field-selector=status.phase!=Running --timeout=60s >/dev/null 2>&1 || true
done
echo "logs of lossy rounds: $out"
