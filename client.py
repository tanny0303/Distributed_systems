"""SyncBoard client.

    python client.py             # Tkinter GUI
    python client.py --cli       # text interface (handy on a second terminal)

The client finds the current leader with a UDP broadcast (WHO_IS_LEADER, plus the
unicast seed list), keeps one TCP connection to it, sends board operations tagged
with (client UUID, request number) and applies the stream of committed, ordered
updates the leader pushes. When the leader fails it rediscovers the new leader and
re-sends every unanswered request; the request IDs make the retries idempotent.
"""
import argparse
import collections
import queue
import socket
import sys
import threading
import time
import uuid

import common as C
from board import Board, STATUSES, describe


class ClientNode:
    def __init__(self, seeds=None, discovery_port=C.DISCOVERY_PORT, verbose=False):
        self.client_id = str(uuid.uuid4())
        self.discovery_port = discovery_port
        self.seeds = seeds or []
        self.verbose = verbose
        self.lock = threading.RLock()
        self.send_lock = threading.Lock()
        self.board = Board()
        self.seq = 0
        self.req_no = 0
        self.pending = collections.OrderedDict()   # req -> op, not yet answered
        self.retry_at = {}
        self.conn = None
        self.leader = None
        self.connected = False
        self.redirect = None
        self.dead = False
        self.last_pong = 0.0
        self.running = True
        self.ui_queue = queue.Queue()    # ("board"|"status"|"result"|"event", payload)
        self.results = {}                # req -> (ok, message) for scripted use

    # ------------------------------------------------------------ public API
    def start(self):
        threading.Thread(target=self.run, daemon=True).start()
        return self

    def stop(self):
        self.running = False
        self._close()

    def submit(self, op):
        with self.lock:
            self.req_no += 1
            req = self.req_no
            self.pending[req] = op
        self._send({"type": "OP", "client": self.client_id, "req": req, "op": op})
        return req

    def cards(self):
        with self.lock:
            return self.board.card_list()

    def wait_result(self, req, timeout=15.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self.lock:
                if req in self.results:
                    return self.results[req]
            time.sleep(0.05)
        return None

    def status_text(self):
        with self.lock:
            if self.connected and self.leader:
                return "Connected to leader {}:{}  |  seq {}  |  {} unanswered request(s)".format(
                    self.leader["ip"], self.leader["tcp"], self.seq, len(self.pending))
            return "Not connected - looking for the leader...  ({} unanswered request(s))".format(len(self.pending))

    # ------------------------------------------------------------ internals
    def _log(self, text):
        if self.verbose:
            print("{} [client {}] {}".format(C.timestamp(), self.client_id[:8], text), flush=True)

    def _notify(self, kind, payload=None):
        self.ui_queue.put((kind, payload))

    def _send(self, msg):
        conn = self.conn
        if conn is None:
            return False
        try:
            with self.send_lock:
                C.send_frame(conn, msg)
            return True
        except OSError:
            self.dead = True
            return False

    def _close(self):
        conn, self.conn = self.conn, None
        if conn:
            try:
                conn.close()
            except OSError:
                pass

    def discover_leader(self):
        sock = C.make_udp_socket(0)
        sock.settimeout(0.2)
        try:
            for target in C.discovery_targets(C.get_local_ip(), self.seeds, self.discovery_port):
                C.safe_sendto(sock, {"type": "WHO_IS_LEADER", "client": self.client_id}, target)
            best = None
            deadline = time.time() + 1.0
            while time.time() < deadline:
                try:
                    data, _addr = sock.recvfrom(65535)
                except socket.timeout:
                    continue
                except OSError:
                    continue
                msg = C.decode(data)
                if not msg or msg["type"] != "LEADER_IS" or not msg.get("leader"):
                    continue
                if msg.get("from_leader"):
                    return msg["leader"]          # the leader itself answered: best answer
                best = best or msg["leader"]
            return best
        finally:
            sock.close()

    def run(self):
        while self.running:
            leader, self.redirect = self.redirect, None
            if leader is None:
                self._notify("status")
                leader = self.discover_leader()
                if leader is None:
                    self._log("no leader answered WHO_IS_LEADER, retrying")
                    continue
            try:
                conn = socket.create_connection((leader["ip"], leader["tcp"]), timeout=2.0)
                conn.settimeout(None)
            except OSError:
                self._log("could not connect to {}:{}".format(leader["ip"], leader["tcp"]))
                time.sleep(0.5)
                continue
            self.conn = conn
            self.dead = False
            self.last_pong = time.time()
            with self.lock:
                self.leader = leader
            self._log("connected to leader {}:{}".format(leader["ip"], leader["tcp"]))
            self._send({"type": "CLIENT_HELLO", "client": self.client_id, "last_seq": self.seq})
            threading.Thread(target=self._reader, args=(conn,), daemon=True).start()
            last_ping = 0.0
            while self.running and not self.dead and self.conn is conn:
                now = time.time()
                if now - last_ping >= C.CLIENT_PING_INTERVAL:
                    last_ping = now
                    self._send({"type": "PING"})
                if now - self.last_pong > C.CLIENT_PING_INTERVAL * C.CLIENT_PONG_MISSES + 1.0:
                    self._log("leader missed {} PONGs - treating it as failed".format(C.CLIENT_PONG_MISSES))
                    break
                with self.lock:
                    due = [r for r, t in self.retry_at.items() if t <= now]
                    for req in due:
                        del self.retry_at[req]
                    resend = [(r, self.pending[r]) for r in due if r in self.pending]
                for req, op in resend:
                    self._send({"type": "OP", "client": self.client_id, "req": req, "op": op})
                time.sleep(0.1)
            if self.conn is conn:
                self._close()
            with self.lock:
                self.connected = False
            self._log("lost the leader - rediscovering")
            self._notify("status")
            if self.redirect is None:
                time.sleep(0.3)

    def _reader(self, conn):
        try:
            while True:
                msg = C.recv_frame(conn)
                if msg is None:
                    break
                self._handle(msg)
        except (OSError, ConnectionError, KeyError):
            pass
        if self.conn is conn:
            self.dead = True

    def _handle(self, msg):
        kind = msg["type"]
        if kind == "PONG":
            self.last_pong = time.time()
        elif kind == "SNAPSHOT":
            with self.lock:
                self.board = Board.from_dict(msg["board"])
                self.seq = msg["seq"]
                self.leader = msg["leader"]
                self.connected = True
                resend = list(self.pending.items())
            self.last_pong = time.time()
            self._log("received board snapshot at seq {} ({} cards)".format(self.seq, len(self.board.cards)))
            for req, op in resend:   # re-send unanswered requests; (client, req) stops duplicates
                self._log("re-sending pending request {} {}".format(req, describe(op)))
                self._send({"type": "OP", "client": self.client_id, "req": req, "op": op})
            self._notify("board")
            self._notify("status")
        elif kind == "EVENT":
            with self.lock:
                if msg["seq"] <= self.seq:
                    return
                if msg["seq"] != self.seq + 1:
                    gap = True
                else:
                    gap = False
                    self.board.apply(msg["op"])
                    self.seq = msg["seq"]
            if gap:
                self._send({"type": "GET_SNAPSHOT"})
                return
            self._notify("event", "seq {}: {}{}".format(
                msg["seq"], describe(msg["op"]), "" if msg["ok"] else " (rejected: {})".format(msg["result"])))
            self._notify("board")
            self._notify("status")
        elif kind == "OP_RESULT":
            with self.lock:
                self.pending.pop(msg["req"], None)
                self.retry_at.pop(msg["req"], None)
                self.results[msg["req"]] = (msg["ok"], msg["message"])
            self._notify("result", (msg["ok"], msg["message"]))
            self._notify("status")
        elif kind == "RETRY":
            with self.lock:
                self.retry_at[msg["req"]] = time.time() + 0.3
        elif kind == "REDIRECT":
            if msg.get("leader"):
                self.redirect = msg["leader"]
                self._log("redirected to leader {}:{}".format(msg["leader"]["ip"], msg["leader"]["tcp"]))
            self.dead = True


# ---------------------------------------------------------------- text interface
STATUS_ALIASES = {"todo": "To Do", "to do": "To Do", "progress": "In Progress", "inprogress": "In Progress",
                  "in progress": "In Progress", "doing": "In Progress", "done": "Done"}

HELP = """commands:
  add <title>             add a card to To Do
  edit <id> <new title>   rename a card
  move <id> todo|progress|done
  del <id>                delete a card
  show                    print the board
  quit"""


def print_board(node):
    cards = node.cards()
    print("-" * 72)
    for status in STATUSES:
        items = ["#{} {}".format(c["id"], c["title"]) for c in cards if c["status"] == status]
        print("{:<12}| {}".format(status, "  |  ".join(items) if items else "(empty)"))
    print("-" * 72)
    print(node.status_text(), flush=True)


def run_cli(node):
    def printer():
        last_status = None
        while True:
            kind, payload = node.ui_queue.get()
            if kind == "event":
                print("<< update " + payload, flush=True)
            elif kind == "result":
                print("<< {} {}".format("OK:" if payload[0] else "REJECTED:", payload[1]), flush=True)
            elif kind == "board":
                print_board(node)
            elif kind == "status":
                text = node.status_text()
                if text != last_status and not node.connected:
                    print("<< " + text, flush=True)
                last_status = text

    threading.Thread(target=printer, daemon=True).start()
    print(HELP)
    for line in sys.stdin:
        parts = line.strip().split(None, 2)
        if not parts:
            continue
        cmd = parts[0].lower()
        try:
            if cmd == "add" and len(parts) >= 2:
                node.submit({"action": "add", "title": line.strip()[4:].strip()})
            elif cmd == "edit" and len(parts) == 3:
                node.submit({"action": "edit", "id": int(parts[1]), "title": parts[2]})
            elif cmd == "move" and len(parts) == 3:
                status = STATUS_ALIASES.get(parts[2].lower(), parts[2])
                node.submit({"action": "move", "id": int(parts[1]), "status": status})
            elif cmd in ("del", "delete") and len(parts) == 2:
                node.submit({"action": "delete", "id": int(parts[1])})
            elif cmd == "show":
                print_board(node)
            elif cmd in ("quit", "exit"):
                break
            else:
                print(HELP)
        except ValueError:
            print("card id must be a number")
    node.stop()


def main(argv=None):
    parser = argparse.ArgumentParser(description="SyncBoard client")
    parser.add_argument("--cli", action="store_true", help="text interface instead of the GUI")
    parser.add_argument("--seeds", help="comma separated server IPs for unicast discovery fallback")
    parser.add_argument("--discovery-port", type=int, default=C.DISCOVERY_PORT)
    parser.add_argument("-v", "--verbose", action="store_true", help="log connection events")
    args = parser.parse_args(argv)
    node = ClientNode(C.load_seeds(args.seeds, args.discovery_port), args.discovery_port,
                      verbose=args.verbose or args.cli).start()
    if args.cli:
        run_cli(node)
    else:
        from task_board_ui import launch
        launch(node)


if __name__ == "__main__":
    main()
