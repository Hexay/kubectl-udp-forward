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
kubectl udp-forward svc/dns 5353:53 5353:53/tcp
kubectl udp-forward deploy/app 5353:kube-dns.kube-system:53
```

## Features

- **Reaches loopback listeners.** The relay runs inside the target pod's
  network namespace, so services bound to `127.0.0.1` work.
- **Survives rolling updates.** For workload and service targets, a standby
  relay is started in the replacement pod while that pod is still starting,
  and traffic moves to it as soon as it is ready.
- **Says when nothing is listening.** A closed UDP port normally looks like
  silence. The relay sees the kernel's "port unreachable" and the plugin prints
  a warning naming the port.
- **TCP on the same command.** A port ending in `/tcp` goes through the same
  relay, for DNS, HTTP/3 and other services that use both protocols on one
  port. New TCP connections follow rolling updates too; connections open
  during a switch are closed.
- **Other hosts through the pod.** `LOCAL:HOST:PORT` sends to a service name or
  IP as seen from the pod, using its DNS and network identity.
- **Any runtime with `--relay-pod`.** For gVisor, Kata, Windows and static
  pods, or when you may not add ephemeral containers, the relay runs in its
  own short-lived pod and reaches the target by pod IP.
- **Several targets at once.** `-f targets.txt` forwards to any number of
  pods, workloads and services across namespaces from one command.
- **Pod Security `restricted` compatible.** The relay runs as non-root with no
  capabilities and a read-only root filesystem.
- **No new pods by default.** Nothing is scheduled. Only
  `pods/ephemeralcontainers` and `pods/portforward` access is needed.
- **kubectl-compatible.** It takes the same resource arguments, port syntax,
  kubeconfig flags and WebSocket/SPDY transport as `kubectl port-forward`.

## Installation

With [krew](https://krew.sigs.k8s.io/):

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
kubectl udp-forward TYPE/NAME [LOCAL_PORT:][HOST:]REMOTE_PORT[/tcp] [...] [flags]
```

`TYPE/NAME` is a pod, a workload (`deploy`, `sts`, `ds`, `rs`, `rc`, `job`)
or a service. Ports follow `kubectl port-forward`: `8125` maps a port to itself,
`5353:53` maps local 5353 to remote 53, and `:7777` picks a free local port.
For a service, `REMOTE_PORT` is the service port and is translated to the
target port. `REMOTE_PORT` may also be a port name: a service port name for a
service, otherwise a container port name in the pod.

| Port argument | Forwards |
| --- | --- |
| `5353:53` | local UDP 5353 to UDP 53 on the pod's loopback |
| `5353:53/tcp` | the same over TCP |
| `5353:dns` | local UDP 5353 to the port named `dns` |
| `5353:10.0.0.10:53` | local UDP 5353 to `10.0.0.10:53`, sent from the pod |
| `kube-dns.kube-system:53` | local UDP 53 to that service, resolved in the pod |
| `5353:[fd00::10]:53/tcp` | an IPv6 host goes in brackets |

With `HOST`, the port is used as given and service port translation does not
apply. If nothing listens on a UDP target, the plugin warns
`nothing is listening on 127.0.0.1:8125/udp as seen from the pod` at most once
every 10 seconds. A firewall that drops packets silently cannot be detected
this way.

| Flag | Default | Description |
| --- | --- | --- |
| `--address` | `localhost` | Local addresses to listen on, comma separated. |
| `--follow` | `true` | Move to a replacement pod when the current one goes away (workload and service targets). |
| `--idle-timeout` | `1m` | Close a UDP session after this long without traffic. |
| `--relay-idle-exit` | `10m` | Stop the relay after this long with no forwarder connected. |
| `--pod-running-timeout` | `1m` | How long to wait for a pod and its relay to be running. |
| `--image` | release image | Relay image to inject. |
| `--ipv6` | `false` | Reach the pod's `[::1]` instead of `127.0.0.1` (ports without `HOST`). |
| `-f`, `--file` | | Forward every target listed in a file (see below). |
| `--relay-pod` | `false` | Run the relay in a separate pod instead of injecting it into the target. |
| `--relay-pod-patch` | | Strategic merge patch (JSON or YAML) applied to the relay pod. |
| `--relay-pod-patch-file` | | File holding that patch. |
| `-V`, `--verbose` | `false` | Log every session. |

All standard kubeconfig flags (`-n`, `--context`, `--kubeconfig`, ...) are
supported.

### Relay pod

```sh
kubectl udp-forward --relay-pod deploy/sandboxed 7777
kubectl udp-forward --relay-pod --relay-pod-patch 'spec: {nodeSelector: {pool: debug}}' svc/game 7777
```

The relay pod is created in the target's namespace (or the one the patch
names), follows rolling updates like the injected relay, and is deleted when
the plugin exits. The patch can set anything on the pod, such as a node
selector, tolerations, labels or a `runtimeClassName`; the container is named
`relay`.

### Several targets

`targets.txt` holds one `[-n NAMESPACE] TYPE/NAME PORT...` per line; blank
lines and lines starting with `#` are ignored:

```
svc/statsd 8125
-n kube-system svc/kube-dns 5353:dns 5353:dns-tcp/tcp
-n game deploy/server :7777
```

```sh
kubectl udp-forward -f targets.txt
```

Every line is forwarded at once, and the command stops if any of them fails.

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
   length, so message boundaries are preserved. Each TCP connection gets its
   own stream too, with an in-band end mark so that a half-close passes
   through at once.
4. Datagrams that arrive together are sent and received in batches on Linux
   (`sendmmsg`, `recvmmsg`), which lowers CPU use under load.
5. A later run reuses a relay that is still running. The relay exits once no
   forwarder has been connected for `--relay-idle-exit`.
6. An idle UDP session holds about 30 KB across the plugin and the relay
   until `--idle-timeout` closes it. The relay's share counts against the
   pod's memory limit, which matters for clients that use a new source port
   per request, such as DNS resolvers.

### Following pods

For workload and service targets the plugin watches the matching pods. It keeps
a standby relay in a second pod, preferring the newest revision. The standby
is injected as soon as a pod is scheduled, before its own containers are up,
and the plugin pings the relay directly instead of waiting for the API to
report it running.

Traffic moves to the standby when the current pod is marked for deletion or
becomes unready, or when the current relay fails. For a workload target it
also moves as soon as the standby's pod is ready on a newer revision, without
waiting for the old pod to go. A service target does not do that, because a
service can front several workloads whose revisions are unrelated. On SIGTERM, a terminating pod's
relay keeps accepting traffic until the forwarder has moved on, then exits.

A rollout loses nothing when the new pod takes longer to become ready than
its relay takes to start. A pod that
is ready at once, with no readiness probe, can be up before its relay; if the
old pod's server also exits immediately on SIGTERM, datagrams sent in that
window are lost. `e2e/bench-follow.sh` measures this worst case: on a GitHub
Actions runner the gap was 0.15 to 0.2 s per restart, and on a node under
heavy I/O load it reached a few seconds.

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

Workload and service targets also need `get` on that resource. With
`--relay-pod`, `create` and `delete` on `pods` replace the
`pods/ephemeralcontainers` rule.

## Limitations

- Ephemeral containers cannot be removed from a pod. Each injected relay stays
  listed as terminated until the pod is replaced.
- Admission policies that allowlist images must allow the relay image, and
  air-gapped clusters need it mirrored.
- Datagrams travel over TCP through the API server, so a lost packet delays
  later ones (head-of-line blocking), as with any port-forward.
- Injection does not work for Windows pods, static pods, or sandboxed
  runtimes such as gVisor and Kata; use `--relay-pod` for those. Under gVisor
  the runtime's port-forward cannot reach the pod's loopback interface, and
  plain `kubectl port-forward` to a loopback listener fails the same way.
- `--relay-pod` cannot reach listeners bound to `127.0.0.1`, is subject to
  NetworkPolicies between the relay pod and the target, and leaves the relay
  pod behind if the plugin is killed without a chance to clean up (it then
  exits after `--relay-idle-exit` and can be deleted).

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
sends traffic to the target's pod IP, which is what `--relay-pod` does here.
Choose krelay for its SOCKS5 proxy or for targets with no pod at all (a bare
host or IP). Choose `udp-forward` when the service listens on loopback, you
may port-forward but not create pods, or the traffic must come from an
existing pod's network identity.

## Development

```sh
go test ./...
e2e/kind.sh            # end-to-end on kind: loopback echo, framing, relay reuse, TCP, host targets, rolling update (UDP and TCP)
e2e/bench-cluster.sh   # throughput, latency, CPU and memory per process; PROFILE=1 adds profiles
e2e/bench-follow.sh    # reply gap across repeated rolling restarts
e2e/bench-path.sh      # instructions and allocations per datagram in our own code
```

The e2e scripts need Linux, Docker, kind and Python 3. They keep the
`udpf-dev` cluster between runs (`CLEAN=1` deletes it). Pushing a `v*` tag
publishes the relay image and release archives.

## License

[Apache-2.0](LICENSE)
