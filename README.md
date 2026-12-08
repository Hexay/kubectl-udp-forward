# kubectl udp-forward

`kubectl port-forward`, but for UDP (kubernetes/kubernetes#47862).

```
kubectl udp-forward pod/coredns-abc 5353:53
kubectl udp-forward -n game deploy/server :7777
kubectl udp-forward svc/statsd 8125
```

## Install

```
kubectl krew install udp-forward          # once it is in the krew index
go install github.com/Hexay/kubectl-udp-forward/cmd/kubectl-udp_forward@latest
```

Release binaries are on the [releases page](https://github.com/Hexay/kubectl-udp-forward/releases). A release build injects the relay image of the same version, `ghcr.io/hexay/kubectl-udp-forward:<version>`. A `go install` or dev build has no default image: pass `--image ghcr.io/hexay/kubectl-udp-forward:latest`.

## How it works

1. A small relay is added to the target pod as an ephemeral container. It shares the pod's network namespace, so it reaches UDP listeners bound to `127.0.0.1`. Relay-pod tools (krelay, kftray) cannot.
2. The relay listens on a random loopback TCP port. The plugin reaches it through an ordinary `pods/portforward`, using the same SPDY/WebSocket dialers as kubectl.
3. Each local UDP source address gets its own stream. The stream starts with a 4-byte header (version, address family, target port), then carries datagrams framed as a 2-byte big-endian length plus payload (`internal/frame`).
4. Sessions close after `--idle-timeout`. The relay exits after `--relay-idle-exit` with no sessions, and a later run reuses a relay that is still running.

## Compared with krelay

[krelay](https://github.com/knight42/krelay) (`kubectl relay`) starts a separate relay pod and sends UDP to the target's pod IP. Use it to reach cluster IPs and hostnames, or several targets at once. Use `udp-forward` when:

- the UDP service listens on `127.0.0.1` inside the pod, which a separate pod cannot reach;
- the namespace enforces Pod Security `restricted` (krelay needs `--patch` there);
- you may port-forward but not create pods or jobs.

krelay also works on Kata and gVisor and does not leave a terminated container in the pod spec.

## Requirements and limits

- RBAC: `get` on pods, `patch` (update) on `pods/ephemeralcontainers`, `create` on `pods/portforward`.
- The relay's security context passes Pod Security `restricted`. Admission policies that allowlist images must allow the relay image, and air-gapped clusters need it mirrored.
- Ephemeral containers cannot be removed. Each injected relay stays listed as terminated until the pod is replaced.
- Not supported: Windows pods, static pods, and sandboxed runtimes (gVisor, Kata). On gVisor the relay injects and runs, but the runtime's port-forward dials loopback in the host network namespace while the pod's sockets live in gVisor's own network stack, so plain TCP `kubectl port-forward` to a loopback listener fails the same way.
- Traffic is UDP carried inside TCP through the apiserver, so there is head-of-line blocking like any port-forward.

## Develop

```
go test ./...
e2e/kind.sh   # Linux + docker + kind + python3: restricted namespace, loopback-only echo, 2 peers, sizes to 60000 B, relay reuse
```

Pushing a `v*` tag runs `.github/workflows/release.yml`. It publishes the relay image and the GoReleaser archives.

## License

Apache-2.0
