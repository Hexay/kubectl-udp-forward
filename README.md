# kubectl udp-forward

[![CI](https://github.com/Hexay/kubectl-udp-forward/actions/workflows/ci.yml/badge.svg)](https://github.com/Hexay/kubectl-udp-forward/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/Hexay/kubectl-udp-forward)](https://github.com/Hexay/kubectl-udp-forward/releases)
[![License](https://img.shields.io/github/license/Hexay/kubectl-udp-forward)](LICENSE)

`kubectl port-forward` for UDP. `kubectl port-forward` only carries TCP
([kubernetes/kubernetes#47862](https://github.com/kubernetes/kubernetes/issues/47862)).
This plugin forwards local UDP ports to a pod, workload or service, using the
same API and permissions model.

```sh
kubectl udp-forward pod/coredns-7db6d8ff4d-abcde 5353:53
kubectl udp-forward -n game deploy/server :7777
kubectl udp-forward svc/statsd 8125
```

## Features

- **Reaches loopback listeners.** The relay runs inside the target pod's
  network namespace, so services bound to `127.0.0.1` work.
- **Survives rolling updates.** For workload and service targets, a hot standby
  relay in a second pod takes over the moment the current pod starts
  terminating. In testing, a rolling restart dropped no datagrams.
- **Pod Security `restricted` compatible.** The relay runs as non-root with no
  capabilities and a read-only root filesystem.
- **No new pods.** Nothing is scheduled. Only `pods/ephemeralcontainers` and
  `pods/portforward` access is needed.
- **kubectl-compatible.** It takes the same resource arguments, port syntax,
  kubeconfig flags and WebSocket/SPDY transport as `kubectl port-forward`.

## Installation

With [krew](https://krew.sigs.k8s.io/) (pending inclusion in the index):

```sh
kubectl krew install udp-forward
```

Or download a binary from the
[releases page](https://github.com/Hexay/kubectl-udp-forward/releases) and put
`kubectl-udp_forward` on your `PATH`.

A release binary uses the relay image of the same version,
`ghcr.io/hexay/kubectl-udp-forward:<version>`. Builds from source
(`go install github.com/Hexay/kubectl-udp-forward/cmd/kubectl-udp_forward@latest`)
have no default image; pass `--image ghcr.io/hexay/kubectl-udp-forward:latest`.

## Usage

```
kubectl udp-forward TYPE/NAME [LOCAL_PORT:]REMOTE_PORT [...] [flags]
```

`TYPE/NAME` is a pod, a workload (`deploy`, `sts`, `ds`, `rs`, `rc`, `job`)
or a service. Ports follow `kubectl port-forward`: `8125` maps a port to itself,
`5353:53` maps local 5353 to remote 53, and `:7777` picks a free local port.
For a service, `REMOTE_PORT` is the service port and is translated to the
target port.

| Flag | Default | Description |
| --- | --- | --- |
| `--address` | `localhost` | Local addresses to listen on, comma separated. |
| `--follow` | `true` | Move to a replacement pod when the current one goes away (workload and service targets). |
| `--idle-timeout` | `1m` | Close a UDP session after this long without traffic. |
| `--relay-idle-exit` | `10m` | Stop the relay after this long with no forwarder connected. |
| `--pod-running-timeout` | `1m` | How long to wait for a pod and its relay to be running. |
| `--image` | release image | Relay image to inject. |
| `--ipv6` | `false` | Reach the pod's `[::1]` instead of `127.0.0.1`. |
| `-V`, `--verbose` | `false` | Log every session. |

All standard kubeconfig flags (`-n`, `--context`, `--kubeconfig`, ...) are
supported.

## How it works

```
 UDP client ──▶ kubectl udp-forward ══ pods/portforward ══▶ relay ──▶ UDP service
 (localhost)       (your machine)       (API server)       (ephemeral   (127.0.0.1
                                                            container)   in the pod)
```

1. A small relay (about 6 MB of memory) is added to the pod as an ephemeral container. It shares the
   pod's network namespace and listens on a random loopback TCP port.
2. The plugin reaches the relay through `pods/portforward`, over WebSocket, or
   over SPDY when WebSocket is unavailable, exactly as kubectl does.
3. Each local UDP peer gets its own stream. Datagrams are framed with a 2-byte
   length, so message boundaries are preserved.
4. A later run reuses a relay that is still running. The relay exits once no
   forwarder has been connected for `--relay-idle-exit`.

### Following pods

For workload and service targets the plugin watches the matching pods. It keeps
a standby relay running in a second pod, preferring the newest revision so
that during a rollout the standby is already on the new version. Switching is
instant when the current pod is marked for deletion or becomes unready, or when
its relay fails. On SIGTERM, a terminating pod's relay keeps accepting traffic
until the forwarder has moved on, then exits.

A pod target is not followed: like `kubectl port-forward`, the command exits
when the pod goes away.

## Permissions

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: udp-forward
rules:
  - apiGroups: [""]
    resources: [pods]
    verbs: [get, list, watch]
  - apiGroups: [""]
    resources: [pods/ephemeralcontainers]
    verbs: [update]
  - apiGroups: [""]
    resources: [pods/portforward]
    verbs: [create]
```

Workload and service targets also need `get` on that resource.

## Limitations

- Ephemeral containers cannot be removed from a pod. Each injected relay stays
  listed as terminated until the pod is replaced.
- Admission policies that allowlist images must allow the relay image, and
  air-gapped clusters need it mirrored.
- Datagrams travel over TCP through the API server, so a lost packet delays
  later ones (head-of-line blocking), as with any port-forward.
- Not supported: Windows pods, static pods, and sandboxed runtimes such as
  gVisor and Kata. Under gVisor the runtime's port-forward cannot reach the
  pod's loopback interface, and plain `kubectl port-forward` to a loopback
  listener fails the same way.

## Performance

Measured with `e2e/bench-cluster.sh` on a local kind cluster (Xeon E-2136,
WebSocket transport, closed-loop echo). Remote clusters add network latency
between you and the API server.

| Datagram | Load | Throughput | Median RTT |
| --- | --- | --- | --- |
| 64 B | 1 peer, 1 in flight | 3.4k pkt/s | 0.28 ms |
| 64 B | 8 peers, 16 in flight each | 76k pkt/s | 1.6 ms |
| 1400 B | 8 peers, 16 in flight each | 56k pkt/s (78 MB/s) | 1.5 ms |
| 8000 B | 8 peers, 16 in flight each | 16k pkt/s (130 MB/s) | 0.7 ms |

## Alternatives

[krelay](https://github.com/knight42/krelay) runs a separate relay pod and
sends traffic to the target's pod IP. Choose krelay to reach cluster IPs,
hostnames or several targets at once, or on gVisor and Kata. Choose
`udp-forward` when the service listens on loopback, the namespace enforces
Pod Security `restricted`, or you may port-forward but not create pods.

## Development

```sh
go test ./...
e2e/kind.sh            # end-to-end on kind: loopback echo, framing, relay reuse, rolling update
e2e/bench-cluster.sh   # throughput, latency, CPU and memory per process; PROFILE=1 adds profiles
```

The e2e scripts need Linux, Docker, kind and Python 3. They keep the
`udpf-dev` cluster between runs (`CLEAN=1` deletes it). Pushing a `v*` tag
publishes the relay image and release archives.

## License

[Apache-2.0](LICENSE)
