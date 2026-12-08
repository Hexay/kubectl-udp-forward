"""Sends a datagram every 50 ms for N seconds; passes if echoes resume after a
rolling restart. Prints the longest gap between replies."""
import socket
import sys
import time

port, duration = int(sys.argv[1]), float(sys.argv[2])
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.setblocking(False)
start = time.monotonic()
replies = []
seq = 0
while time.monotonic() - start < duration:
    s.sendto(str(seq).encode(), ("127.0.0.1", port))
    seq += 1
    deadline = time.monotonic() + 0.05
    while time.monotonic() < deadline:
        try:
            s.recv(65535)
            replies.append(time.monotonic() - start)
        except BlockingIOError:
            time.sleep(0.005)

if not replies:
    sys.exit("FAIL follow: no replies at all")
gap = max((b - a for a, b in zip(replies, replies[1:])), default=0)
tail = [t for t in replies if t > duration - 5]
print(f"follow: {len(replies)}/{seq} replies, longest gap {gap:.1f} s, {len(tail)} in last 5 s")
if not tail:
    sys.exit("FAIL follow: replies did not resume after the restart")
print("PASS follow: traffic resumed through the replacement pod")
