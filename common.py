"""Shared constants and socket helpers for SyncBoard.

Everything here is built directly on Python's ``socket`` module:
- TCP messages are length-prefixed JSON frames (4-byte big-endian length + UTF-8 JSON).
- UDP messages are one JSON object per datagram.
"""
import json
import os
import socket
import struct
import time

# ---------------------------------------------------------------- constants
DISCOVERY_PORT = 50000          # well-known UDP port for broadcast discovery
MULTICAST_GROUP = "239.1.2.3"   # IP multicast group of the servers (class D, administratively scoped)
MULTICAST_PORT = 5007
MULTICAST_TTL = 1               # stay on the local network
HEARTBEAT_INTERVAL = 1.0        # leader -> replicas
HEARTBEAT_MISSES = 3            # missed heartbeats before a failure is suspected
ANNOUNCE_INTERVAL = 2.0         # leader re-announces itself by broadcast
RETRANSMIT_INTERVAL = 0.5       # unacknowledged UPDATEs are resent this often
MAX_RETRIES = 5                 # ... this many times before the replica is suspected
CLIENT_PING_INTERVAL = 2.0      # client -> leader PING over TCP
CLIENT_PONG_MISSES = 2          # missed PONGs before the client declares the leader dead
DISCOVERY_WINDOW = 3.0          # how long a starting server looks for an existing leader
ELECTION_TIMEOUT = 5.0          # restart an election that did not finish
TCP_TIMEOUT = 2.0
MAX_FRAME = 16 * 1024 * 1024
MAX_RESEND_BATCH = 50

SEEDS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "seeds.txt")


# ---------------------------------------------------------------- encoding
def encode(msg):
    return json.dumps(msg, separators=(",", ":")).encode("utf-8")


def decode(data):
    try:
        msg = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if isinstance(msg, dict) and isinstance(msg.get("type"), str):
        return msg
    return None


# ---------------------------------------------------------------- TCP framing
def send_frame(sock, msg):
    data = encode(msg)
    sock.sendall(struct.pack("!I", len(data)) + data)


def _recv_exact(sock, size):
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def recv_frame(sock):
    """Return the next message, or None when the peer closed the connection."""
    header = _recv_exact(sock, 4)
    if header is None:
        return None
    (length,) = struct.unpack("!I", header)
    if length > MAX_FRAME:
        raise ConnectionError("frame too large")
    data = _recv_exact(sock, length)
    if data is None:
        return None
    msg = decode(data)
    if msg is None:
        raise ConnectionError("malformed frame")
    return msg


def tcp_request(ip, port, msg, timeout=TCP_TIMEOUT, want_reply=False):
    """Open a short-lived TCP connection, send one frame, optionally read one reply."""
    with socket.create_connection((ip, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        send_frame(sock, msg)
        if want_reply:
            return recv_frame(sock)
    return None


# ---------------------------------------------------------------- UDP helpers
def make_udp_socket(port=0, reuse=False):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if reuse:
        # Several servers on one laptop all listen on the discovery port.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        # Windows: stop ICMP "port unreachable" from breaking recvfrom().
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except (OSError, ValueError):
            pass
    sock.bind(("", port))
    return sock


def set_multicast_sender(sock, local_ip):
    """Send multicasts of this socket through the adapter that has local_ip."""
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, MULTICAST_TTL)
    # On by default, but other servers on the same laptop depend on it.
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(local_ip))


def make_multicast_receiver(local_ip):
    """Socket that has joined MULTICAST_GROUP on the adapter that has local_ip."""
    sock = make_udp_socket(MULTICAST_PORT, reuse=True)
    try:
        membership = socket.inet_aton(MULTICAST_GROUP) + socket.inet_aton(local_ip)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
    except OSError:
        sock.close()
        raise
    return sock


def safe_sendto(sock, msg, addr):
    try:
        sock.sendto(encode(msg), addr)
        return True
    except OSError:
        return False


def get_local_ip():
    """IP of the interface that has the default route (no packet is actually sent)."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


def parse_seeds(text, default_port):
    """'192.168.1.5, 192.168.1.6:50001' -> [('192.168.1.5', 50000), ('192.168.1.6', 50001)]"""
    seeds = []
    for item in (text or "").replace(";", ",").replace("\n", ",").split(","):
        item = item.split("#", 1)[0].strip()
        if not item:
            continue
        if ":" in item:
            host, port = item.rsplit(":", 1)
            seeds.append((host.strip(), int(port)))
        else:
            seeds.append((item, default_port))
    return seeds


def load_seeds(arg, default_port):
    """Seed list for unicast discovery: --seeds, else $SYNCBOARD_SEEDS, else seeds.txt."""
    if arg:
        return parse_seeds(arg, default_port)
    if os.environ.get("SYNCBOARD_SEEDS"):
        return parse_seeds(os.environ["SYNCBOARD_SEEDS"], default_port)
    if os.path.exists(SEEDS_FILE):
        with open(SEEDS_FILE, encoding="utf-8") as handle:
            return parse_seeds(handle.read(), default_port)
    return []


def local_ips():
    ips = set()
    try:
        ips.update(socket.gethostbyname_ex(socket.gethostname())[2])
    except OSError:
        pass
    return ips


def discovery_targets(local_ip, seeds, port):
    """Limited broadcast, subnet broadcasts (/24 guess) of every local interface, and the
    seed list (unicast fallback). Directed broadcasts matter on laptops with several
    adapters (hotspot + Wi-Fi + VirtualBox), where 255.255.255.255 leaves by one only."""
    targets = [("255.255.255.255", port)]
    for ip in [local_ip] + sorted(local_ips()):
        parts = ip.split(".")
        if len(parts) == 4 and not ip.startswith(("127.", "169.254.")):
            target = (".".join(parts[:3] + ["255"]), port)
            if target not in targets:
                targets.append(target)
    for seed in seeds:
        if seed not in targets:
            targets.append(seed)
    return targets


def timestamp():
    now = time.time()
    return time.strftime("%H:%M:%S", time.localtime(now)) + ".%03d" % int((now % 1) * 1000)
