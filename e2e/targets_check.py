"""Checks TCP forwards and forwards to another host for the kind e2e.
usage: targets_check.py TCP_ECHO_PORT DNS_PORT
TCP_ECHO_PORT forwards to a TCP echo server; DNS_PORT forwards to the cluster
DNS service on both UDP and TCP."""
import socket
import struct
import sys
import time

echo_port, dns_port = int(sys.argv[1]), int(sys.argv[2])
NAME = "kubernetes.default.svc.cluster.local"


def read_all(s):
    chunks = []
    while chunk := s.recv(65536):
        chunks.append(chunk)
    return b"".join(chunks)


def read_exact(s, n):
    data = b""
    while len(data) < n:
        chunk = s.recv(n - len(data))
        if not chunk:
            sys.exit(f"FAIL: stream ended after {len(data)} of {n} bytes")
        data += chunk
    return data


def dns_query():
    labels = b"".join(bytes([len(p)]) + p.encode() for p in NAME.split("."))
    return struct.pack(">HHHHHH", 0x1234, 0x0100, 1, 0, 0, 0) + labels + b"\0" + struct.pack(">HH", 1, 1)


def check_answer(reply, via):
    ident, flags, _, answers = struct.unpack(">HHHH", reply[:8])
    if ident != 0x1234 or flags & 0xF or answers < 1:
        sys.exit(f"FAIL: DNS over {via}: id {ident:#x} flags {flags:#x} answers {answers}")


# the client half-closes and still expects the whole echo back
payload = bytes(range(256)) * 4096
with socket.create_connection(("127.0.0.1", echo_port), timeout=20) as s:
    s.sendall(payload)
    s.shutdown(socket.SHUT_WR)
    if read_all(s) != payload:
        sys.exit("FAIL: TCP echo after half-close differs")
print(f"PASS tcp: {len(payload)} bytes echoed after the client half-closed")

# a short exchange must not wait on the forwarder to notice either close
times = []
for _ in range(20):
    t = time.perf_counter()
    with socket.create_connection(("127.0.0.1", echo_port), timeout=20) as s:
        s.sendall(b"ping")
        s.shutdown(socket.SHUT_WR)
        if read_all(s) != b"ping":
            sys.exit("FAIL: short TCP exchange differs")
    times.append((time.perf_counter() - t) * 1000)
times.sort()
print(f"tcp connect+echo+close x20: p50 {times[10]:.1f} ms, max {times[-1]:.1f} ms")
if times[10] > 250:
    sys.exit("FAIL: a short TCP exchange takes too long to complete")

with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
    s.settimeout(10)
    s.sendto(dns_query(), ("127.0.0.1", dns_port))
    check_answer(s.recvfrom(4096)[0], "UDP")
with socket.create_connection(("127.0.0.1", dns_port), timeout=10) as s:
    query = dns_query()
    s.sendall(struct.pack(">H", len(query)) + query)
    (length,) = struct.unpack(">H", read_exact(s, 2))
    check_answer(read_exact(s, length), "TCP")
print(f"PASS host target: {NAME} resolved through the pod over UDP and TCP")
