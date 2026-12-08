# Shared helpers for e2e/*.sh; source it. Needs docker, kind, kubectl, go.
here=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
bin=$here/bin
set -E
trap 'echo "FAIL: ${BASH_SOURCE[0]##*/}:$LINENO: $BASH_COMMAND (exit $?)" >&2' ERR

# timed LABEL CMD...: run CMD and log its wall time to stderr, so every run
# shows where its time went.
timed() {
  local label=$1 start=$SECONDS
  shift
  "$@"
  local rc=$?
  printf '[%3ds] %s\n' $((SECONDS - start)) "$label" >&2
  return $rc
}

# ensure_cluster NAME: reuse a healthy cluster; a listed one can be a
# half-deleted leftover without a kubeconfig entry, so recreate that.
ensure_cluster() {
  local name=$1
  if kind get clusters 2>/dev/null | grep -qx "$name" &&
    kind export kubeconfig --name "$name" >/dev/null 2>&1 &&
    kubectl --context "kind-$name" get --raw /readyz >/dev/null 2>&1; then
    kubectl config use-context "kind-$name" >/dev/null
    return
  fi
  delete_cluster "$name"
  kind create cluster --name "$name" --config "$here/e2e/kind-config.yaml" --wait 600s >/dev/null
}

# delete_cluster NAME: kind delete can fail on a docker kill that never
# reports its exit; retry with docker rm.
delete_cluster() {
  local name=$1
  for _ in 1 2 3 4 5; do
    kind delete cluster --name "$name" >/dev/null 2>&1
    kind get clusters 2>/dev/null | grep -qx "$name" || return 0
    docker rm -f "$name-control-plane" >/dev/null 2>&1 || true
    sleep 5
  done
}

# load_image CLUSTER REPO PKG [ARGS...]: build PKG on the host (keeping the Go
# build cache), wrap it in a scratch image tagged by content hash, load it into
# the cluster and print the image name. Same code, same tag; new code never
# collides with a relay still running from an older build.
load_image() {
  local cluster=$1 repo=$2 pkg=$3
  shift 3
  local ctx name=${pkg##*/}
  ctx=$(mktemp -d)
  CGO_ENABLED=0 GOOS=linux timed "go build $name" go -C "$here" build -trimpath -o "$ctx/$name" "$pkg" || return 1
  local image="$repo:$(sha256sum "$ctx/$name" | cut -c1-12)"
  # kind load re-streams the image even when the node has it; skip that
  if docker exec "$cluster-control-plane" crictl inspecti -q "$image" >/dev/null 2>&1; then
    rm -rf "$ctx"
    echo "$image"
    return
  fi
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    local entry=""
    for a in "/$name" "$@"; do entry+="\"$a\","; done
    printf 'FROM scratch\nCOPY %s /%s\nUSER 65532:65532\nENTRYPOINT [%s]\n' "$name" "$name" "${entry%,}" |
      docker build -q -t "$image" -f - "$ctx" >/dev/null || return 1
  fi
  rm -rf "$ctx"
  timed "kind load $name" kind load docker-image "$image" --name "$cluster" >/dev/null 2>&1 || return 1
  echo "$image"
}

build_plugin() {
  go -C "$here" build -o "$bin/kubectl-udp_forward" ./cmd/kubectl-udp_forward
}

# apply_pod NS NAME IMAGE ARGS...: (re)create a single-container pod; pods are
# immutable, so a changed image means a new pod. Waits for Ready.
apply_pod() {
  local ns=$1 name=$2 image=$3
  shift 3
  local current
  current=$(kubectl -n "$ns" get pod "$name" -o jsonpath='{.spec.containers[0].image}' 2>/dev/null || true)
  if [[ $current != "$image" ]]; then
    [[ -n $current ]] && kubectl -n "$ns" delete pod "$name" --wait >/dev/null
    kubectl -n "$ns" run "$name" --image "$image" --image-pull-policy Never --restart Never -- "$@" >/dev/null
  fi
  kubectl -n "$ns" wait --for=condition=Ready "pod/$name" --timeout=300s >/dev/null
}

# start_forward LOG ARGS...: start the plugin in the background, set $fwd, and
# return once it is forwarding.
start_forward() {
  local log=$1
  shift
  "$bin/kubectl-udp_forward" "$@" >"$log" 2>&1 &
  fwd=$!
  for _ in $(seq 120); do
    grep -q "Forwarding from" "$log" && return 0
    kill -0 "$fwd" 2>/dev/null || break
    sleep 0.5
  done
  cat "$log"
  echo "FAIL: forwarder did not start" >&2
  return 1
}
