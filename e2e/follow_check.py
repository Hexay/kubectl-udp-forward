"""Sends a datagram every 50 ms until the forwarder logs a pod switch, then 5 s
more (at most MAX_SECONDS); passes if it switched and replies flowed after.
Prints the longest gap between replies, counting silence at either end.
usage: follow_check.py PORT FORWARDER_LOG MAX_SECONDS"""
import socket
import sys
import time

port, log, limit = int(sys.argv[1]), sys.argv[2], float(sys.argv[3])
SWITCHED = "Now forwarding to pod"
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.setblocking(False)
start = time.monotonic()
replies = []
seq = 0
switched_at = None
next_check = 0.0
while True:
    now = time.monotonic() - start
    if now >= limit or (switched_at is not None and now >= switched_at + 5):
        break
    if switched_at is None and now >= next_check:
        next_check = now + 0.25
        with open(log) as f:
            if SWITCHED in f.read():
                switched_at = now
    s.sendto(str(seq).encode(), ("127.0.0.1", port))
    seq += 1
    deadline = time.monotonic() + 0.05
    while time.monotonic() < deadline:
        try:
            s.recv(65535)
            replies.append(time.monotonic() - start)
        except BlockingIOError:
            time.sleep(0.005)

end = time.monotonic() - start
ends = [0, *replies, end]
gap = max(b - a for a, b in zip(ends, ends[1:]))
after = [t for t in replies if switched_at is not None and t > switched_at]
print(f"follow: {len(replies)}/{seq} replies, longest gap {gap:.1f} s, switch at {switched_at or 0:.1f} s, {len(after)} after it")
if switched_at is None:
    sys.exit(f"FAIL follow: forwarder never switched pods within {limit:.0f} s")
# one datagram per ~55 ms: a healthy 5 s answers ~90
if len(after) < 60:
    sys.exit("FAIL follow: replies did not resume after the switch")
print("PASS follow: traffic resumed through the replacement pod")
