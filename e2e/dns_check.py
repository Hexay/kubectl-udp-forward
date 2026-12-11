"""Resolves a cluster name through a forward to the cluster DNS, for the kind e2e.
usage: dns_check.py PORT LABEL [udp]
Queries over UDP and TCP on PORT, or UDP only with a third argument."""
import socket
import struct
import sys

port, label = int(sys.argv[1]), sys.argv[2]
udp_only = len(sys.argv) > 3
NAME = "kubernetes.default.svc.cluster.local"


def read_exact(s, n):
    data = b""
    while len(data) < n:
        chunk = s.recv(n - len(data))
        if not chunk:
            sys.exit(f"FAIL {label}: stream ended after {len(data)} of {n} bytes")
        data += chunk
    return data


def dns_query():
    labels = b"".join(bytes([len(p)]) + p.encode() for p in NAME.split("."))
    return struct.pack(">HHHHHH", 0x1234, 0x0100, 1, 0, 0, 0) + labels + b"\0" + struct.pack(">HH", 1, 1)


def check_answer(reply, via):
    ident, flags, _, answers = struct.unpack(">HHHH", reply[:8])
    if ident != 0x1234 or flags & 0xF or answers < 1:
        sys.exit(f"FAIL {label}: DNS over {via}: id {ident:#x} flags {flags:#x} answers {answers}")


with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
    s.settimeout(10)
    s.sendto(dns_query(), ("127.0.0.1", port))
    check_answer(s.recvfrom(4096)[0], "UDP")
if not udp_only:
    with socket.create_connection(("127.0.0.1", port), timeout=10) as s:
        query = dns_query()
        s.sendall(struct.pack(">H", len(query)) + query)
        (length,) = struct.unpack(">H", read_exact(s, 2))
        check_answer(read_exact(s, length), "TCP")
print(f"PASS {label}: {NAME} resolved over {'UDP' if udp_only else 'UDP and TCP'}")
