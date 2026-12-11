"""Opens a TCP connection every 50 ms and echoes a line through it, until the
forwarder logs a pod switch and then 5 s more (at most MAX_SECONDS). Passes if
it switched and new connections worked after. Connections cut by the switch
are expected to fail; prints the longest gap between successes.
usage: follow_tcp_check.py PORT FORWARDER_LOG MAX_SECONDS"""
import socket
import sys
import time

port, log, limit = int(sys.argv[1]), sys.argv[2], float(sys.argv[3])
SWITCHED = "Now forwarding to pod"
start = time.monotonic()
ok = []
tries = 0
switched_at = None
while True:
    now = time.monotonic() - start
    if now >= limit or (switched_at is not None and now >= switched_at + 5):
        break
    if switched_at is None:
        with open(log) as f:
            if SWITCHED in f.read():
                switched_at = now
    tries += 1
    line = f"{tries}\n".encode()
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1) as s:
            s.sendall(line)
            if s.recv(64) == line:
                ok.append(time.monotonic() - start)
    except OSError:
        pass
    time.sleep(0.05)

end = time.monotonic() - start
ends = [0, *ok, end]
gap = max(b - a for a, b in zip(ends, ends[1:]))
after = [t for t in ok if switched_at is not None and t > switched_at]
print(f"follow tcp: {len(ok)}/{tries} connections, longest gap {gap:.2f} s, {len(after)} after the switch")
if switched_at is None:
    sys.exit(f"FAIL follow tcp: forwarder never switched pods within {limit:.0f} s")
if len(after) < 30:
    sys.exit("FAIL follow tcp: connections did not resume after the switch")
print("PASS follow tcp: new connections reach the replacement pod")
