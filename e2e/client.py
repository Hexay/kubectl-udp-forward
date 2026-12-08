"""UDP client for the kind e2e: checks exact echo per peer, then latency."""
import socket
import statistics
import sys
import time

port = int(sys.argv[1])
target = ("127.0.0.1", port)


def peer():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.settimeout(5)
    return s


def round_trip(s, payload):
    s.sendto(payload, target)
    data, _ = s.recvfrom(65535)
    if data != payload:
        sys.exit(f"FAIL: sent {len(payload)} bytes, got {len(data)} back")


a, b = peer(), peer()
for n in (1, 512, 1400, 9000, 0, 60000):
    round_trip(a, b"a" * n)
    round_trip(b, b"b" * n)
print("PASS boundaries: 2 peers x sizes 1..60000 echoed exactly")

times = []
for _ in range(1000):
    t = time.perf_counter()
    round_trip(a, b"x" * 64)
    times.append((time.perf_counter() - t) * 1000)
times.sort()
print(f"latency 64B x1000: p50 {statistics.median(times):.2f} ms, p99 {times[989]:.2f} ms")
