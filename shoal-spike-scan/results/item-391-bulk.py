"""A paced bulk flow with no Shoal in it, for item 391's diagnostic (docs/src/appendix/known-issues.md).

    python3 -I item-391-bulk.py sink <port> <secs>                       # on the receiving host
    python3 -I item-391-bulk.py send <host> <port> <bytes/s> <start> <secs>   # on the node's host

`send` waits until `start` (unix seconds), opens two connections to the sink, paces each to half the
rate with SO_MAX_PACING_RATE and bounds its unsent bytes to 256 KiB with TCP_NOTSENT_LOWAT, as a scan's
two connections are paced by a node at a share of its link (F147), and keeps them full for `secs`.
`sink` accepts the two connections and reads them to their end, or until `secs` pass. Neither writes
a file; each prints one line of what it moved.
"""
import selectors
import socket
import sys
import time

SO_MAX_PACING_RATE = 47
TCP_NOTSENT_LOWAT = 25
CONNECTIONS = 2


def sink(port, secs):
    """Accept the sender's connections and read them until they end or the time is up."""
    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("0.0.0.0", port))
    listener.listen(CONNECTIONS)
    listener.settimeout(secs)
    end = time.time() + secs
    conns, read = [], 0
    try:
        while len(conns) < CONNECTIONS:
            conn, _ = listener.accept()
            conn.setblocking(False)
            conns.append(conn)
    except socket.timeout:
        pass
    sel = selectors.DefaultSelector()
    for conn in conns:
        sel.register(conn, selectors.EVENT_READ)
    open_conns = len(conns)
    while open_conns and time.time() < end:
        for key, _ in sel.select(timeout=0.5):
            data = key.fileobj.recv(1 << 20)
            if not data:
                sel.unregister(key.fileobj)
                open_conns -= 1
            read += len(data)
    print(f"sink read {read} bytes on {len(conns)} connections")


def send(host, port, rate, start, secs):
    """Keep two paced connections full from `start` for `secs`."""
    time.sleep(max(0.0, start - time.time()))
    socks = []
    for _ in range(CONNECTIONS):
        sock = socket.create_connection((host, port))
        sock.setsockopt(socket.SOL_SOCKET, SO_MAX_PACING_RATE, rate // CONNECTIONS)
        sock.setsockopt(socket.IPPROTO_TCP, TCP_NOTSENT_LOWAT, 256 * 1024)
        sock.setblocking(False)
        socks.append(sock)
    sel = selectors.DefaultSelector()
    for sock in socks:
        sel.register(sock, selectors.EVENT_WRITE)
    chunk, sent, began = b"\0" * (256 * 1024), 0, time.time()
    while time.time() < began + secs:
        for key, _ in sel.select(timeout=0.1):
            try:
                sent += key.fileobj.send(chunk)
            except BlockingIOError:
                pass
    for sock in socks:
        sock.close()
    took = time.time() - began
    print(f"sent {sent} bytes in {took:.1f} s, {sent / took / 1e6:.1f} MB/s")


if __name__ == "__main__":
    if sys.argv[1] == "sink":
        sink(int(sys.argv[2]), float(sys.argv[3]))
    elif sys.argv[1] == "send":
        send(sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), float(sys.argv[5]), float(sys.argv[6]))
    else:
        sys.exit(__doc__)
