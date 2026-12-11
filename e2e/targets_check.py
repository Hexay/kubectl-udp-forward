"""Checks a TCP forward to an echo server for the kind e2e.
usage: targets_check.py TCP_ECHO_PORT"""
import socket
import sys
import time

echo_port = int(sys.argv[1])


def read_all(s):
    chunks = []
    while chunk := s.recv(65536):
        chunks.append(chunk)
    return b"".join(chunks)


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
