#!/usr/bin/env bash
# Cluster benchmark on kind: throughput and RTT through the real port-forward
# path, with CPU time and RSS per process. Linux only; takes ~/bench.lock.
# usage: e2e/bench-cluster.sh [DURATION]
#   The cluster persists between runs (CLEAN=1 deletes it after). PROFILE=1
#   adds a perf profile; KUBECTL_PORT_FORWARD_WEBSOCKETS=false benchmarks SPDY.
set -euo pipefail
source "$(dirname "$0")/lib.sh"
dur=${1:-15s}
cluster=udpf-dev
node=$cluster-control-plane
ns=udpf-bench
log=$(mktemp)

cleanup() {
  [[ -n ${fwd:-} ]] && kill "$fwd" 2>/dev/null || true
  [[ ${CLEAN:-} == 1 ]] && delete_cluster "$cluster"
  true
}
trap cleanup EXIT

timed cluster ensure_cluster "$cluster"
relay_image=$(timed "build+load relay" load_image "$cluster" udp-forward-relay ./cmd/udp-forward-relay)
echo_image=$(timed "build+load echo" load_image "$cluster" udpbench ./e2e/udpbench)
timed "build plugin" build_plugin
go -C "$here" build -o "$bin/udpbench" ./e2e/udpbench
kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
timed "echo pod" apply_pod "$ns" echo "$echo_image" echo -listen 127.0.0.1:5300

fwd_args=(-n "$ns" pod/echo 15500:5300 --image "$relay_image")
timed "forward up" start_forward "$log" "${fwd_args[@]}"
ticks() { awk '{print $14 + $15}' "/proc/$1/stat"; }

# host PIDs on the data path; comm is truncated to 15 chars. Other pods on the
# shared cluster run relays too: ours is the one that burns CPU in warm-up.
declare -A pid=([plugin]=$fwd) relay_ticks=()
while read -r p comm; do
  case $comm in
    kube-apiserver | kubelet | containerd) pid[$comm]=$p ;;
    udp-forward-rel) relay_ticks[$p]=$(ticks "$p") ;;
  esac
done < <(docker top "$node" -eo pid,comm | tail -n +2)
"$bin/udpbench" load -target 127.0.0.1:15500 -duration 2s >/dev/null
best=-1
for p in "${!relay_ticks[@]}"; do
  d=$(($(ticks "$p") - relay_ticks[$p]))
  ((d > best)) && best=$d pid[relay]=$p
done
procs=(plugin relay kube-apiserver kubelet containerd)
rss() { awk '/VmRSS/ {print $2}' "/proc/$1/status"; }
hz=$(getconf CLK_TCK)

run() {
  local size=$1 peers=$2 window=$3
  declare -A before
  for p in "${procs[@]}"; do before[$p]=$(ticks "${pid[$p]}"); done
  local res n pps mbps loss p50 p99 cpu=""
  res=$("$bin/udpbench" load -target 127.0.0.1:15500 -size "$size" -peers "$peers" -window "$window" -duration "$dur")
  read -r n pps mbps loss p50 p99 < <(jq -r '[.Received, (.PPS|floor), .MBps, .LossPct, .P50us, .P99us] | @tsv' <<<"$res")
  for p in "${procs[@]}"; do
    cpu+=$(awk -v d=$(($(ticks "${pid[$p]}") - before[$p])) -v hz="$hz" -v n="$n" 'BEGIN {printf " %7.1f", n ? d / hz * 1e6 / n : 0}')
  done
  printf '%-5s %-6s %-6s %9s %8.1f %6.2f %7s %7s %s\n' "$size" "$peers" "$window" "$pps" "$mbps" "$loss" "$p50" "$p99" "$cpu"
}

# profile: Go CPU and allocation profiles of the plugin (a fresh forwarder; the relay is
# reused) and perf of the relay, under the 1400-byte load.
profile() {
  kill "$fwd"
  wait "$fwd" 2>/dev/null || true
  local prof=$here/bin/plugin.pprof mem=$here/bin/plugin.mem.pprof
  UDPF_CPUPROFILE=$prof UDPF_MEMPROFILE=$mem start_forward "$log" "${fwd_args[@]}"
  # root-owned dir: fs.protected_regular stops root opening a user's file in /tmp
  local dir
  dir=$(sudo mktemp -d)
  "$bin/udpbench" load -target 127.0.0.1:15500 -size 1400 -peers 8 -window 16 -duration 10s >/dev/null &
  local load=$!
  sudo perf record -q -F 1999 -g -o "$dir/perf.data" -p "${pid[relay]}" -- sleep 9
  wait "$load"
  echo "plugin RSS after load: $(rss "$fwd") KiB"
  kill "$fwd"
  wait "$fwd" 2>/dev/null || true
  echo "== plugin: cumulative (Go)"
  go tool pprof -top -cum -nodecount=40 "$bin/kubectl-udp_forward" "$prof" 2>/dev/null | tail -n +6 | cut -c1-140
  echo "== plugin: allocated bytes, whole run (Go)"
  go tool pprof -sample_index=alloc_space -top -cum -nodecount=45 "$bin/kubectl-udp_forward" "$mem" 2>/dev/null | tail -n +5 | cut -c1-140
  echo "== plugin: live heap at exit (Go)"
  go tool pprof -sample_index=inuse_space -top -nodecount=15 "$bin/kubectl-udp_forward" "$mem" 2>/dev/null | tail -n +5 | cut -c1-140
  echo "== relay: self time (perf)"
  sudo perf report -q -i "$dir/perf.data" --no-children --sort dso,sym --stdio -g none 2>/dev/null |
    grep -v '^$' | head -20 | cut -c1-120 || true
  sudo rm -rf "$dir"
}

exec 9>~/bench.lock
flock 9
printf '%-5s %-6s %-6s %9s %8s %6s %7s %7s  %s\n' size peers window pps MB/s loss% p50us p99us "CPU us per datagram: ${procs[*]}"
for size in 64 1400 8000; do
  run "$size" 1 1
  run "$size" 8 16
done
echo "RSS KiB: plugin $(rss "$fwd"), relay $(rss "${pid[relay]}")"
[[ ${PROFILE:-} == 1 ]] && timed profile profile
flock -u 9
