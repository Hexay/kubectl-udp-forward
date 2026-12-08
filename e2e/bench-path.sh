#!/usr/bin/env bash
# In-process data-path benchmark with load-independent instruction counts.
# usage: e2e/bench-path.sh [SRC_DIR] [OPS]   (Linux, needs perf; takes ~/bench.lock)
set -euo pipefail
src=${1:-$(cd "$(dirname "$0")/.." && pwd)}
ops=${2:-200000}
bin=$(mktemp)
(cd "$src" && go test -c -o "$bin" ./internal/forward/)
cpus=${BENCH_CPUS:-0-4,6-10}
for size in 64 1400 8000; do
  for peers in 1 8; do
    name="BenchmarkPath/size=$size/peers=$peers"
    out=$(flock ~/bench.lock taskset -c "$cpus" perf stat -x, -e instructions:u,instructions:k \
      "$bin" -test.run='^$' -test.bench="^${name}\$" -test.benchtime="${ops}x" 2>&1)
    line=$(grep '^Benchmark' <<<"$out" | awk '{print $3, $4, $7, $8, $9, $10}')
    iu=$(grep 'instructions:u' <<<"$out" | cut -d, -f1)
    ik=$(grep 'instructions:k' <<<"$out" | cut -d, -f1)
    printf '%-34s %s  instr/op user %d kernel %d\n' "$name" "$line" $((iu / ops)) $((ik / ops))
  done
done
rm -f "$bin"
