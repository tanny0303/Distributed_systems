"""SyncBoard server: one replica of the fault-tolerant Kanban board.

Run several of these (on one or more laptops). They discover each other with UDP
broadcast (plus a unicast seed list), elect a leader with the LeLann-Chang-Roberts
ring algorithm, and the leader acts as the sequencer of a reliable, totally ordered
multicast (UPDATE / ACK / NACK / holdback queue) to the replicas, on top of IP multicast.

    python server.py                       # defaults: auto IP, random TCP/UDP ports
    python server.py --seeds 192.168.0.12  # unicast fallback when broadcast is blocked
    python server.py --drop 0.2            # simulate 20% loss of UPDATE/ACK/NACK datagrams
"""
import argparse
import collections
import queue
import random
import socket
import sys
import threading
import time
import uuid

import common as C
from board import Board, describe

LOOKING, REPLICA, LEADER = "LOOKING", "REPLICA", "LEADER"
LOSSY_TYPES = {"UPDATE", "ACK", "NACK"}


def ring_key(info):
    """The LCR ring is ordered by IP:port (uuid only breaks exact ties)."""
    try:
        ip = tuple(int(part) for part in info["ip"].split("."))
    except ValueError:
        ip = (999,)
    return (ip, int(info["tcp"]), info["uuid"])


def short(uid):
    return uid[:8] if uid else "-"


def addr_of(info):
    return "{}:{}".format(info["ip"], info["tcp"])


class ClientSession:
    """One TCP connection from a client to the leader."""

    def __init__(self, conn, addr, client_id):
        self.conn = conn
        self.addr = addr
        self.client_id = client_id
        self.send_lock = threading.Lock()

    def send(self, msg):
        try:
            with self.send_lock:
                C.send_frame(self.conn, msg)
            return True
        except OSError:
            return False

    def close(self):
        try:
            self.conn.close()
        except OSError:
            pass


class Server:
    def __init__(self, args):
        self.uuid = str(uuid.uuid4())
        self.ip = args.ip or C.get_local_ip()
        self.discovery_port = args.discovery_port
        self.seeds = C.load_seeds(args.seeds, self.discovery_port)
        self.targets = C.discovery_targets(self.ip, self.seeds, self.discovery_port)
        self.drop_rate = args.drop
        self.lock = threading.RLock()
        self.running = True

        self.tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_sock.bind(("", args.tcp_port))
        self.tcp_sock.listen(32)
        self.udp_sock = C.make_udp_socket(args.udp_port)
        self.disc_sock = C.make_udp_socket(self.discovery_port, reuse=True)
        self.mcast_error = None
        self.mcast_sock = None             # receives the UPDATEs sent to the multicast group
        try:
            C.set_multicast_sender(self.udp_sock, self.ip)
            self.mcast_sock = C.make_multicast_receiver(self.ip)
        except OSError as error:           # still works: missing UPDATEs are resent by unicast
            self.mcast_error = error
        self.me = {
            "uuid": self.uuid,
            "ip": self.ip,
            "tcp": self.tcp_sock.getsockname()[1],
            "udp": self.udp_sock.getsockname()[1],
        }

        # --- group membership / roles
        self.role = LOOKING
        self.leader = None                 # info dict of the current leader
        self.view_num = 0
        self.members = {self.uuid: self.me}  # group view: uuid -> info (includes leader)

        # --- replicated state
        self.board = Board()
        self.entries = []                  # delivered log, entries[i]["seq"] == i + 1
        self.holdback = {}                 # seq -> entry received out of order
        self.requests = {}                 # "client:req" -> seq  (duplicate suppression)
        self.last_req = {}                 # client -> highest request number in the log
        self.commit_index = 0              # replicas learn it from heartbeats

        # --- leader-only state
        self.held_ops = []                 # (session, msg) received while paused, in arrival order
        self.rejected = {}                 # "client:req" -> why the request was refused
        self.acked = {}                    # uuid -> highest seq acknowledged (cumulative)
        self.stuck = {}                    # uuid -> retransmission rounds without progress
        self.last_hb_ack = {}              # uuid -> time of last HEARTBEAT_ACK
        self.sent_time = {}                # seq -> time first multicast
        self.snapshot_sent = {}            # uuid -> time we last sent a snapshot
        self.sessions = {}                 # client_id -> ClientSession
        self.push_queue = queue.Queue()    # ordered outbound traffic to clients

        # --- replica / election state
        self.last_heartbeat = time.time()
        self.participant = False
        self.election_started = 0.0
        self.seen_ring_msgs = collections.deque(maxlen=256)  # ids of ELECTION/ELECTED already handled
        self.paused = False                # leader holds back new ops while electing
        self.known_peers = {}              # LOOKING servers we heard during discovery
        self.pending_leader = None         # leader that answered our HELLO
        self.pending_until = 0.0
        self.looking_active = False
        self.last_announce = 0.0

    # ================================================================ utils
    def say(self, text):
        print("{} [{} {:<7}] {}".format(C.timestamp(), short(self.uuid), self.role, text), flush=True)

    @property
    def last_seq(self):
        return len(self.entries)

    def candidate(self):
        """LCR compares (last delivered seq, UUID): the most up-to-date server wins."""
        return [self.last_seq, self.uuid]

    def replicas(self):
        return [info for uid, info in self.members.items() if uid != self.uuid]

    def ring(self):
        return sorted(self.members.values(), key=ring_key)

    def send_udp(self, info, msg):
        C.safe_sendto(self.udp_sock, msg, (info["ip"], info["udp"]))

    def multicast(self, msg):
        """Send one datagram that reaches every server in the multicast group."""
        C.safe_sendto(self.udp_sock, msg, (C.MULTICAST_GROUP, C.MULTICAST_PORT))

    def simulate_loss(self, msg):
        """True if this received datagram should be ignored (--drop)."""
        if not self.drop_rate or msg["type"] not in LOSSY_TYPES or random.random() >= self.drop_rate:
            return False
        detail = msg.get("entry", {}).get("seq", msg.get("upto", msg.get("from", "")))
        self.say("(simulated loss) dropped {} {} from {}".format(msg["type"], detail, short(msg.get("uuid"))))
        return True

    def broadcast(self, msg):
        for target in self.targets:
            C.safe_sendto(self.udp_sock, msg, target)

    def spawn(self, target, *args):
        thread = threading.Thread(target=target, args=args, daemon=True)
        thread.start()
        return thread

    # ================================================================ start-up
    def start(self):
        self.say("SyncBoard server {} at {}  (tcp {}, udp {}, discovery udp {})".format(
            self.uuid, self.ip, self.me["tcp"], self.me["udp"], self.discovery_port))
        if self.seeds:
            self.say("seed list for unicast discovery: {}".format(
                ", ".join("{}:{}".format(*seed) for seed in self.seeds)))
        if self.drop_rate:
            self.say("simulating {:.0%} loss of received UPDATE/ACK/NACK datagrams".format(self.drop_rate))
        if self.mcast_error:
            self.say("IP multicast is not available on {} ({}) - updates arrive by unicast resend only".format(
                self.ip, self.mcast_error))
        else:
            self.say("joined multicast group {}:{}".format(C.MULTICAST_GROUP, C.MULTICAST_PORT))
        self.spawn(self.tcp_loop)
        self.spawn(self.udp_loop, self.udp_sock)
        self.spawn(self.udp_loop, self.disc_sock)
        if self.mcast_sock:
            self.spawn(self.udp_loop, self.mcast_sock)
        self.spawn(self.heartbeat_loop)
        self.spawn(self.monitor_loop)
        self.spawn(self.retransmit_loop)
        self.spawn(self.push_loop)
        self.begin_looking(None)

    def begin_looking(self, leader_hint):
        with self.lock:
            self.role = LOOKING
            self.leader = None
            self.members = {self.uuid: self.me}
            self.holdback = {}
            self.held_ops = []             # clients resend them to the new leader
            self.pending_leader = leader_hint
            self.pending_until = time.time() + 6 if leader_hint else 0.0
            if self.looking_active:
                return
            self.looking_active = True
        self.spawn(self.discovery_phase)

    def discovery_phase(self):
        """Broadcast HELLO; join an existing leader, otherwise start an election."""
        self.say("LOOKING: broadcasting HELLO to find the group (discovery)")
        deadline = time.time() + C.DISCOVERY_WINDOW
        hello = {"type": "HELLO", "uuid": self.uuid, "info": self.me}
        while self.running:
            with self.lock:
                if self.role != LOOKING:
                    self.looking_active = False
                    return
                now = time.time()
                if self.pending_leader and now > self.pending_until:
                    self.say("leader {} did not finish our join - looking again".format(
                        addr_of(self.pending_leader)))
                    self.pending_leader = None
                    deadline = now + C.DISCOVERY_WINDOW
                target = self.pending_leader
                if target is None and now >= deadline:
                    break
            if target:
                self.send_udp(target, hello)
            else:
                self.broadcast(hello)
            time.sleep(0.5 if target else 1.0)
        with self.lock:
            self.looking_active = False
            if self.role != LOOKING:
                return
            self.members = {self.uuid: self.me}
            self.members.update(self.known_peers)
            peers = len(self.known_peers)
        self.start_election("system start: no leader found, {} other new server(s) heard".format(peers))

    # ================================================================ network loops
    def tcp_loop(self):
        while self.running:
            try:
                conn, addr = self.tcp_sock.accept()
            except OSError:
                continue
            self.spawn(self.handle_tcp, conn, addr)

    def udp_loop(self, sock):
        while self.running:
            try:
                data, addr = sock.recvfrom(65535)
            except OSError:   # includes Windows ConnectionResetError
                continue
            msg = C.decode(data)
            if msg is None or msg.get("uuid") == self.uuid or self.simulate_loss(msg):
                continue
            try:
                self.handle_udp(msg, addr)
            except Exception as error:  # keep the node alive on a bad message
                self.say("error while handling {}: {!r}".format(msg.get("type"), error))

    def handle_tcp(self, conn, addr):
        try:
            conn.settimeout(5.0)
            first = C.recv_frame(conn)
            if first is None:
                return
            kind = first["type"]
            if kind == "CLIENT_HELLO":
                self.serve_client(conn, addr, first)
                return
            if kind == "SNAPSHOT":
                ok = self.install_snapshot(first)
                C.send_frame(conn, {"type": "SNAPSHOT_OK" if ok else "SNAPSHOT_REJECTED", "uuid": self.uuid})
            elif kind == "SYNC_REQ":
                C.send_frame(conn, self.sync_reply(first))
            conn.close()
            if kind == "ELECTION":
                self.on_election(first)
            elif kind == "ELECTED":
                self.on_elected(first)
        except (OSError, ValueError, KeyError) as error:
            if not isinstance(error, OSError):
                self.say("bad TCP message from {}: {!r}".format(addr, error))
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def handle_udp(self, msg, addr):
        kind = msg["type"]
        if kind == "HELLO":
            self.on_hello(msg["info"])
        elif kind == "HELLO_REPLY":
            with self.lock:
                if self.role == LOOKING:
                    self.known_peers[msg["info"]["uuid"]] = msg["info"]
        elif kind == "WELCOME":
            with self.lock:
                if self.role == LOOKING:
                    self.pending_leader = msg["leader"]
                    self.pending_until = time.time() + 6
                    self.say("leader {} welcomed us, waiting for board snapshot".format(addr_of(msg["leader"])))
        elif kind == "WHO_IS_LEADER":
            with self.lock:
                leader = self.leader if self.role in (LEADER, REPLICA) else None
                is_leader = self.role == LEADER
            if leader:
                C.safe_sendto(self.udp_sock, {"type": "LEADER_IS", "uuid": self.uuid,
                                              "leader": leader, "from_leader": is_leader}, addr)
        elif kind == "LEADER_ANNOUNCE":
            self.on_announce(msg)
        elif kind == "HEARTBEAT":
            self.on_heartbeat(msg)
        elif kind == "HEARTBEAT_ACK":
            self.on_heartbeat_ack(msg)
        elif kind == "UPDATE":
            self.on_update(msg)
        elif kind == "ACK":
            with self.lock:
                if self.role == LEADER and msg["uuid"] in self.members:
                    self.process_ack(msg["uuid"], msg["upto"])
        elif kind == "NACK":
            self.on_nack(msg)
        elif kind == "REJOIN":
            with self.lock:
                if self.role != REPLICA:
                    return
                self.say("leader says we are not in its view - rejoining")
            self.begin_looking(msg["leader"])

    # ================================================================ discovery / join
    def on_hello(self, info):
        uid = info["uuid"]
        snapshot = None
        with self.lock:
            if self.role == LEADER:
                now = time.time()
                new = uid not in self.members
                if not new and now - self.snapshot_sent.get(uid, 0) < 2.0:
                    return
                if new:
                    self.members[uid] = info
                    self.view_num += 1
                    self.say("JOIN: server {} at {} added -> view {} with {} servers".format(
                        short(uid), addr_of(info), self.view_num, len(self.members)))
                self.snapshot_sent[uid] = now
                self.acked[uid] = self.last_seq     # it receives everything up to here in the snapshot
                self.stuck[uid] = 0
                self.last_hb_ack[uid] = now
                snapshot = self.snapshot_msg()
                self.send_udp(info, {"type": "WELCOME", "uuid": self.uuid, "leader": self.me})
                self.send_heartbeats()               # multicast the new view
            elif self.role == REPLICA and self.leader:
                self.send_udp(self.leader, {"type": "HELLO", "uuid": self.uuid, "info": info})
            elif self.role == LOOKING:
                if uid not in self.known_peers:
                    self.say("discovered another new server {} at {}".format(short(uid), addr_of(info)))
                self.known_peers[uid] = info
                self.send_udp(info, {"type": "HELLO_REPLY", "uuid": self.uuid, "info": self.me})
        if snapshot is not None:
            self.spawn(self.send_snapshot, info, snapshot, new)

    def snapshot_msg(self):
        return {
            "type": "SNAPSHOT", "uuid": self.uuid, "leader": self.me, "view": self.view_num,
            "members": list(self.members.values()), "board": self.board.to_dict(),
            "log": list(self.entries), "commit": self.commit_index,
        }

    def send_snapshot(self, info, snapshot, new):
        try:
            reply = C.tcp_request(info["ip"], info["tcp"], snapshot, timeout=3.0, want_reply=True)
            ok = reply is not None and reply["type"] == "SNAPSHOT_OK"
        except OSError:
            ok = False
        if not ok:
            self.remove_member(info["uuid"], "state transfer failed")
            return
        self.say("state transfer to {} done (board snapshot + {} log entries)".format(
            short(info["uuid"]), len(snapshot["log"])))
        if new:
            self.join_election(info["uuid"])

    def install_snapshot(self, msg):
        with self.lock:
            if self.role == LEADER:
                return False
            self.board = Board.from_dict(msg["board"])
            self.entries = list(msg["log"])
            self.commit_index = msg["commit"]
            self.requests = {}
            self.last_req = {}
            for entry in self.entries:
                self.index_request(entry)
            self.holdback = {}
            self.role = REPLICA
            self.leader = msg["leader"]
            self.members = {m["uuid"]: m for m in msg["members"]}
            self.view_num = msg["view"]
            self.last_heartbeat = time.time()
            self.pending_leader = None
            self.participant = False
            self.say("JOINED view {} as replica of leader {} - snapshot up to seq {} (board {})".format(
                self.view_num, addr_of(self.leader), self.last_seq, self.board.digest()))
            return True

    def join_election(self, uid):
        """Election also runs when a new server joins (it may be the best candidate)."""
        deadline = time.time() + 3.0
        while time.time() < deadline:
            with self.lock:
                if self.role != LEADER:
                    return
                if self.commit_index == self.last_seq and all(
                        self.acked.get(r["uuid"], 0) >= self.last_seq for r in self.replicas()):
                    break
            time.sleep(0.1)
        self.start_election("new server {} joined".format(short(uid)))

    def on_announce(self, msg):
        leader = msg["leader"]
        step_down = False
        with self.lock:
            if self.role == LOOKING and self.pending_leader is None:
                self.pending_leader = leader
                self.pending_until = time.time() + 6
            elif self.role == LEADER and tuple(msg["cand"]) > tuple(self.candidate()):
                self.say("another leader {} with better candidate {} - stepping down".format(
                    addr_of(leader), msg["cand"]))
                step_down = True
        if step_down:
            self.push_queue.put(("redirect_all", leader))
            self.begin_looking(leader)

    # ================================================================ heartbeats & failure detection
    def send_heartbeats(self):
        msg = {"type": "HEARTBEAT", "uuid": self.uuid, "leader": self.me, "view": self.view_num,
               "members": list(self.members.values()), "last": self.last_seq,
               "commit": self.commit_index}
        for info in self.replicas():
            self.send_udp(info, msg)

    def heartbeat_loop(self):
        while self.running:
            with self.lock:
                if self.role == LEADER:
                    self.send_heartbeats()
                    if time.time() - self.last_announce >= C.ANNOUNCE_INTERVAL:
                        self.last_announce = time.time()
                        self.broadcast({"type": "LEADER_ANNOUNCE", "uuid": self.uuid, "leader": self.me,
                                        "cand": self.candidate(), "view": self.view_num})
            time.sleep(C.HEARTBEAT_INTERVAL)

    def on_heartbeat(self, msg):
        leader = msg["leader"]
        rejoin = False
        with self.lock:
            if self.role == LOOKING:
                if self.pending_leader is None:
                    self.pending_leader = leader
                    self.pending_until = time.time() + 6
                return
            if self.role == LEADER:
                better = tuple([msg["last"], leader["uuid"]]) > tuple(self.candidate())
                members = {m["uuid"]: m for m in msg["members"]}
                if better and self.participant and self.uuid in members:
                    # The election we take part in already produced this leader; its
                    # heartbeat overtook the ELECTED message travelling the ring.
                    self.say("heartbeat from newly elected leader {} - stepping down".format(addr_of(leader)))
                    self.role = REPLICA
                    self.leader = leader
                    self.members = members
                    self.view_num = msg["view"]
                    self.participant = False
                    self.paused = False
                    self.held_ops = []
                    self.last_heartbeat = time.time()
                    self.push_queue.put(("redirect_all", leader))
                elif better:
                    self.on_announce({"leader": leader, "cand": [msg["last"], leader["uuid"]]})
                return
            same = self.leader is not None and self.leader["uuid"] == leader["uuid"]
            if not same and self.leader is not None and msg["view"] < self.view_num:
                return  # stale leader
            members = {m["uuid"]: m for m in msg["members"]}
            if self.uuid not in members:
                rejoin = True
            else:
                if not same:
                    self.say("following leader {}".format(addr_of(leader)))
                self.leader = leader
                self.last_heartbeat = time.time()
                if msg["view"] != self.view_num or set(members) != set(self.members):
                    self.say("VIEW {}: {}".format(msg["view"], ", ".join(
                        "{}@{}".format(short(m["uuid"]), addr_of(m)) for m in sorted(members.values(), key=ring_key))))
                self.members = members
                self.view_num = msg["view"]
                self.commit_index = max(self.commit_index, min(msg["commit"], self.last_seq))
                if msg["last"] > self.last_seq:
                    # gap detection: even a lost *last* UPDATE is recovered
                    self.send_udp(leader, {"type": "NACK", "uuid": self.uuid, "from": self.last_seq + 1})
                self.send_udp(leader, {"type": "HEARTBEAT_ACK", "uuid": self.uuid, "upto": self.last_seq,
                                       "info": self.me})
        if rejoin:
            self.say("not in leader's view - rejoining")
            self.begin_looking(leader)

    def on_heartbeat_ack(self, msg):
        uid = msg["uuid"]
        with self.lock:
            if self.role != LEADER:
                return
            if uid not in self.members:
                self.send_udp(msg["info"], {"type": "REJOIN", "uuid": self.uuid, "leader": self.me})
                return
            self.last_hb_ack[uid] = time.time()
            self.process_ack(uid, msg["upto"])

    def monitor_loop(self):
        """Failure detector: replicas watch the leader, the leader watches replicas."""
        limit = C.HEARTBEAT_INTERVAL * C.HEARTBEAT_MISSES
        while self.running:
            time.sleep(0.2)
            now = time.time()
            reason = None
            dead = []
            with self.lock:
                if self.role == REPLICA and not self.participant and now - self.last_heartbeat > limit:
                    old = self.leader
                    if old:
                        self.say("LEADER {} SUSPECTED: missed {} heartbeats".format(addr_of(old), C.HEARTBEAT_MISSES))
                        self.members.pop(old["uuid"], None)
                    self.leader = None
                    reason = "leader failure"
                elif self.role == LEADER:
                    dead = [r["uuid"] for r in self.replicas()
                            if now - self.last_hb_ack.get(r["uuid"], now) > limit + 0.5]
                if self.participant and now - self.election_started > C.ELECTION_TIMEOUT:
                    self.participant = False
                    if self.role == LEADER:
                        self.say("election did not finish - continuing as leader")
                        self.resume_ops()
                    else:
                        reason = "previous election timed out"
            for uid in dead:
                self.remove_member(uid, "missed {} heartbeat ACKs".format(C.HEARTBEAT_MISSES))
            if reason:
                self.start_election(reason)

    def remove_member(self, uid, why):
        with self.lock:
            if uid == self.uuid or uid not in self.members:
                return
            info = self.members.pop(uid)
            for table in (self.acked, self.stuck, self.last_hb_ack, self.snapshot_sent):
                table.pop(uid, None)
            if self.role == LEADER:
                self.view_num += 1
                self.say("VIEW CHANGE: removed {} at {} ({}) -> view {} with {} servers".format(
                    short(uid), addr_of(info), why, self.view_num, len(self.members)))
                self.send_heartbeats()
                self.try_commit()
            else:
                self.say("removed {} from local view ({})".format(short(uid), why))

    # ================================================================ total-order multicast
    def index_request(self, entry):
        client = entry["client"]
        self.requests["{}:{}".format(client, entry["req"])] = entry["seq"]
        self.last_req[client] = max(entry["req"], self.last_req.get(client, 0))

    def deliver(self, entry):
        """Apply one update in sequence order (caller holds the lock)."""
        entry = dict(entry)
        ok, message = self.board.apply(entry["op"])
        entry["ok"], entry["result"] = ok, message
        self.entries.append(entry)
        self.index_request(entry)
        self.say("DELIVER seq={} {} (client {} req {}) -> board {}".format(
            entry["seq"], describe(entry["op"]), short(entry["client"]), entry["req"], self.board.digest()))
        return entry

    def drain_holdback(self):
        while self.last_seq + 1 in self.holdback:
            self.deliver(self.holdback.pop(self.last_seq + 1))
        for seq in [s for s in self.holdback if s <= self.last_seq]:
            del self.holdback[seq]

    def update_msg(self, entry):
        return {"type": "UPDATE", "uuid": self.uuid, "view": self.view_num, "entry": entry}

    def on_update(self, msg):
        with self.lock:
            if self.role != REPLICA or not self.leader or msg["uuid"] != self.leader["uuid"]:
                return
            entry = msg["entry"]
            seq = entry["seq"]
            if seq == self.last_seq + 1:
                self.deliver(entry)
                self.drain_holdback()
            elif seq > self.last_seq + 1:
                if seq not in self.holdback:
                    self.holdback[seq] = entry
                    self.say("HOLDBACK seq={} (waiting for seq {}) -> NACK".format(seq, self.last_seq + 1))
                self.send_udp(self.leader, {"type": "NACK", "uuid": self.uuid, "from": self.last_seq + 1})
            # cumulative ACK (also re-ACKs duplicates)
            self.send_udp(self.leader, {"type": "ACK", "uuid": self.uuid, "upto": self.last_seq})

    def on_nack(self, msg):
        with self.lock:
            if self.role != LEADER or msg["uuid"] not in self.members:
                return
            info = self.members[msg["uuid"]]
            start = max(1, int(msg["from"]))
            batch = self.entries[start - 1:start - 1 + C.MAX_RESEND_BATCH]
            if batch:
                self.say("NACK from {} -> resending seq {}..{}".format(short(info["uuid"]), start, batch[-1]["seq"]))
            for entry in batch:
                self.send_udp(info, self.update_msg(entry))

    def process_ack(self, uid, upto):
        if upto > self.acked.get(uid, 0):
            self.acked[uid] = min(upto, self.last_seq)
            self.stuck[uid] = 0
            self.try_commit()

    def try_commit(self):
        """Commit in seq order once every live replica in the view has ACKed."""
        if self.role != LEADER:
            return
        while self.commit_index < self.last_seq:
            nxt = self.commit_index + 1
            if any(self.acked.get(r["uuid"], 0) < nxt for r in self.replicas()):
                break
            self.commit_index = nxt
            self.sent_time.pop(nxt, None)
            self.push_queue.put(("commit", self.entries[nxt - 1]))

    def retransmit_loop(self):
        while self.running:
            time.sleep(C.RETRANSMIT_INTERVAL)
            suspects = []
            with self.lock:
                if self.role != LEADER:
                    continue
                now = time.time()
                for info in self.replicas():
                    uid = info["uuid"]
                    nxt = self.acked.get(uid, 0) + 1
                    if nxt > self.last_seq or now - self.sent_time.get(nxt, 0) < C.RETRANSMIT_INTERVAL:
                        continue
                    self.stuck[uid] = self.stuck.get(uid, 0) + 1
                    if self.stuck[uid] > C.MAX_RETRIES:
                        suspects.append(uid)
                        continue
                    batch = self.entries[nxt - 1:nxt - 1 + C.MAX_RESEND_BATCH]
                    self.say("RETRANSMIT seq {}..{} to {} (retry {}/{})".format(
                        nxt, batch[-1]["seq"], short(uid), self.stuck[uid], C.MAX_RETRIES))
                    for entry in batch:
                        self.send_udp(info, self.update_msg(entry))
            for uid in suspects:
                self.remove_member(uid, "no ACK after {} retransmissions".format(C.MAX_RETRIES))

    # ================================================================ clients
    def serve_client(self, conn, addr, hello):
        client_id = hello["client"]
        with self.lock:
            leader = self.leader if self.role != LEADER else None
            is_leader = self.role == LEADER
        if not is_leader:
            try:
                C.send_frame(conn, {"type": "REDIRECT", "leader": leader})
            except OSError:
                pass
            return
        session = ClientSession(conn, addr, client_id)
        with self.lock:
            old = self.sessions.get(client_id)
            self.sessions[client_id] = session
        if old:
            old.close()
        self.say("CLIENT {} connected from {}:{}".format(short(client_id), addr[0], addr[1]))
        self.push_queue.put(("hello", session))
        conn.settimeout(C.CLIENT_PING_INTERVAL * (C.CLIENT_PONG_MISSES + 1))
        reason = "closed the connection"
        try:
            while True:
                msg = C.recv_frame(conn)
                if msg is None:
                    break
                kind = msg["type"]
                if kind == "PING":
                    session.send({"type": "PONG"})
                elif kind == "OP":
                    self.on_client_op(session, msg)
                elif kind == "GET_SNAPSHOT":
                    self.push_queue.put(("hello", session))
        except socket.timeout:
            reason = "stopped sending PINGs"
        except (OSError, ConnectionError, KeyError):
            reason = "connection failed"
        with self.lock:
            if self.sessions.get(client_id) is session:
                del self.sessions[client_id]
                self.say("CLIENT {} {} - session closed".format(short(client_id), reason))
        session.close()

    def on_client_op(self, session, msg):
        """Sequence one request. Requests of one client are always applied in the order sent."""
        req, op = msg["req"], msg["op"]
        if not isinstance(req, int):
            return
        with self.lock:
            if self.role != LEADER:
                self.push_queue.put(("direct", session, {"type": "REDIRECT", "leader": self.leader}))
                return
            if self.sessions.get(session.client_id) is not session:
                return  # replaced by a newer connection, on which the client sends it again
            if self.paused:
                self.held_ops.append((session, msg))
                return
            key = "{}:{}".format(session.client_id, req)
            if key in self.requests:
                seq = self.requests[key]
                if seq <= self.commit_index:
                    entry = self.entries[seq - 1]
                    self.say("DUPLICATE request {} req {} -> answered from log (seq {})".format(
                        short(session.client_id), req, seq))
                    self.push_queue.put(("direct", session, self.result_msg(entry)))
                return  # still uncommitted: the commit will answer it
            why = self.rejected.get(key)
            if why is None and req < self.last_req.get(session.client_id, 0):
                # A later request is in the log, so an earlier leader refused this one and its
                # answer got lost. Applying it now would break the client's own order.
                why = "Request was rejected."
            if why is None:
                ok, why = self.board.check(op)
            else:
                ok = False
            if not ok:
                self.rejected[key] = why
                self.push_queue.put(("direct", session, {"type": "OP_RESULT", "req": req, "ok": False,
                                                         "message": why, "seq": None}))
                return
            entry = self.deliver({"seq": self.last_seq + 1, "op": op, "client": session.client_id, "req": req})
            self.sent_time[entry["seq"]] = time.time()
            if self.replicas():
                self.multicast(self.update_msg(entry))
            self.try_commit()

    def resume_ops(self):
        """End the pause and sequence the held requests first (caller holds the lock)."""
        self.paused = False
        held, self.held_ops = self.held_ops, []
        for session, msg in held:
            self.on_client_op(session, msg)

    def committed_board(self):
        """The board without updates that a replica has not ACKed yet (caller holds the lock)."""
        if self.commit_index == self.last_seq:
            return self.board
        board = Board()
        for entry in self.entries[:self.commit_index]:
            board.apply(entry["op"])
        return board

    @staticmethod
    def result_msg(entry):
        return {"type": "OP_RESULT", "req": entry["req"], "ok": entry["ok"],
                "message": entry["result"], "seq": entry["seq"]}

    def push_loop(self):
        """Single thread that writes to clients, so updates are pushed in commit order."""
        while self.running:
            item = self.push_queue.get()
            kind = item[0]
            if kind == "commit":
                entry = item[1]
                event = {"type": "EVENT", "seq": entry["seq"], "op": entry["op"], "ok": entry["ok"],
                         "result": entry["result"], "client": entry["client"]}
                with self.lock:
                    sessions = list(self.sessions.values())
                    origin = self.sessions.get(entry["client"])
                for session in sessions:
                    session.send(event)
                if origin:
                    origin.send(self.result_msg(entry))
                self.say("COMMIT seq={} (all replicas ACKed) -> pushed to {} client(s)".format(
                    entry["seq"], len(sessions)))
            elif kind == "hello":
                session = item[1]
                with self.lock:
                    if self.role == LEADER:
                        msg = {"type": "SNAPSHOT", "board": self.committed_board().to_dict(),
                               "seq": self.commit_index, "leader": self.me,
                               "servers": len(self.members)}
                    else:
                        msg = {"type": "REDIRECT", "leader": self.leader}
                session.send(msg)
            elif kind == "direct":
                item[1].send(item[2])
            elif kind == "redirect_all":
                with self.lock:
                    sessions = list(self.sessions.values())
                    self.sessions = {}
                for session in sessions:
                    session.send({"type": "REDIRECT", "leader": item[1]})
                    session.close()

    # ================================================================ LCR election
    def start_election(self, reason):
        with self.lock:
            if self.participant and time.time() - self.election_started < C.ELECTION_TIMEOUT:
                return
            self.participant = True
            self.election_started = time.time()
            if self.role == LEADER:
                self.paused = True
            ring = self.ring()
            cand = self.candidate()
            self.say("ELECTION started ({}). ring by IP:port = [{}], my candidate (seq {}, {})".format(
                reason, ", ".join(addr_of(i) for i in ring), cand[0], short(cand[1])))
        if len(ring) <= 1:
            self.become_leader()
            return
        if not self.forward_ring({"type": "ELECTION", "id": str(uuid.uuid4()), "uuid": self.uuid,
                                  "cand": cand, "cand_info": self.me}):
            self.become_leader()

    def forward_ring(self, msg):
        """Send to the next live neighbour in the ring; skip neighbours that are down."""
        while True:
            with self.lock:
                ring = self.ring()
                idx = [i["uuid"] for i in ring].index(self.uuid)
                succ = ring[(idx + 1) % len(ring)]
            if succ["uuid"] == self.uuid:
                return False
            try:
                C.tcp_request(succ["ip"], succ["tcp"], msg)
                return True
            except OSError:
                self.say("ring neighbour {} unreachable - skipping it".format(addr_of(succ)))
                if self.role == LEADER:
                    self.remove_member(succ["uuid"], "unreachable in ring")
                else:
                    with self.lock:
                        self.members.pop(succ["uuid"], None)

    def already_seen(self, msg):
        """True if this ring message was here before (caller holds the lock).

        Its originator normally takes it off the ring. A second visit means the originator
        crashed: drop the message without touching any timer, so that the survivors time
        out and start a new election instead of forwarding it forever.
        """
        if msg["id"] in self.seen_ring_msgs:
            self.say("{}: message came round again, its originator is gone -> drop".format(msg["type"]))
            return True
        self.seen_ring_msgs.append(msg["id"])
        return False

    def on_election(self, msg):
        cand = msg["cand"]
        won = False
        out = None
        with self.lock:
            if self.already_seen(msg):
                return
            if self.role == LEADER:
                self.paused = True
            if self.role == LOOKING:
                self.members.update(self.known_peers)
            info = msg["cand_info"]
            if info["uuid"] not in self.members:
                self.members[info["uuid"]] = info
            if cand[1] == self.uuid:
                won = True
            else:
                mine = self.candidate()
                if tuple(cand) > tuple(mine):
                    out = msg
                    self.say("ELECTION: candidate (seq {}, {}) beats mine -> forward".format(cand[0], short(cand[1])))
                elif not self.participant:
                    out = dict(msg, id=str(uuid.uuid4()), cand=mine, cand_info=self.me)
                    self.say("ELECTION: my candidate (seq {}, {}) beats (seq {}, {}) -> replace".format(
                        mine[0], short(mine[1]), cand[0], short(cand[1])))
                else:
                    self.say("ELECTION: dropping weaker candidate (seq {}, {})".format(cand[0], short(cand[1])))
                if out:   # a dropped weaker candidate must not delay our own timeout
                    self.participant = True
                    self.election_started = time.time()
        if won:
            self.become_leader()
        elif out:
            if not self.forward_ring(out):
                self.become_leader()

    def become_leader(self):
        with self.lock:
            if self.role == LEADER and not self.participant:
                return
            was_leader = self.role == LEADER
            self.role = LEADER
            self.leader = self.me
            self.paused = True
            peers = self.replicas()
            self.say("won the election (seq {}) - becoming LEADER".format(self.last_seq))
            start = self.last_seq + 1
            now = time.time()
            for info in peers:   # fresh failure-detector state for the new leadership
                self.last_hb_ack[info["uuid"]] = now
                self.stuck[info["uuid"]] = 0
            if not was_leader:
                self.acked = {}
                self.sent_time = {}
                self.held_ops = []
                self.rejected = {}
        # fetch any updates the other servers have that we are missing (in parallel)
        replies = {}

        def ask(info):
            try:
                replies[info["uuid"]] = C.tcp_request(info["ip"], info["tcp"], {
                    "type": "SYNC_REQ", "uuid": self.uuid, "from": start}, timeout=1.5, want_reply=True)
            except OSError:
                pass

        workers = [self.spawn(ask, info) for info in peers]
        for worker in workers:
            worker.join()
        found = {}
        alive = []
        confirmed = []                     # last seq of every replica that is following the group
        for info in peers:
            reply = replies.get(info["uuid"])
            if not reply:
                self.say("server {} did not answer sync - dropping it".format(addr_of(info)))
                continue
            alive.append((info, reply["last"]))
            if reply["ready"]:
                confirmed.append(reply["last"])
            for entry in reply["entries"]:
                found[entry["seq"]] = entry
        with self.lock:
            recovered = 0
            while self.last_seq + 1 in found:
                self.deliver(found[self.last_seq + 1])
                recovered += 1
            if recovered:
                self.say("recovered {} update(s) from replicas during takeover".format(recovered))
            now = time.time()
            for info in peers:
                if info["uuid"] not in [i["uuid"] for i, _ in alive]:
                    for table in (self.acked, self.stuck, self.last_hb_ack):
                        table.pop(info["uuid"], None)
            self.members = {self.uuid: self.me}
            for info, last in alive:
                self.members[info["uuid"]] = info
                self.acked[info["uuid"]] = min(last, self.last_seq)
                self.stuck[info["uuid"]] = 0
                self.last_hb_ack[info["uuid"]] = now
            if not was_leader:
                # Every committed update is on all survivors, so we hold all of them. Our extra
                # entries stay uncommitted until the lagging replicas have fetched them (heartbeat
                # gap detection + NACK) and ACKed; only then do clients get to see them.
                self.commit_index = max(self.commit_index, min(confirmed + [self.last_seq]))
            self.try_commit()
            self.view_num += 1
            self.participant = False
            self.resume_ops()
            self.holdback = {}
            self.say("LEADER of view {} with {} server(s), last seq {}, board {}".format(
                self.view_num, len(self.members), self.last_seq, self.board.digest()))
            elected = {"type": "ELECTED", "id": str(uuid.uuid4()), "uuid": self.uuid, "leader": self.me,
                       "view": self.view_num, "members": list(self.members.values())}
            self.send_heartbeats()
            self.last_announce = 0.0
        if not was_leader:
            self.push_queue.put(("redirect_all", self.me))
        self.forward_ring(elected)

    def on_elected(self, msg):
        leader = msg["leader"]
        if leader["uuid"] == self.uuid:
            self.say("ELECTED message travelled the whole ring - election complete")
            return
        rejoin = False
        with self.lock:
            if self.already_seen(msg):
                return
            was_leader = self.role == LEADER
            self.participant = False
            self.paused = False
            self.held_ops = []
            self.holdback = {}
            members = {m["uuid"]: m for m in msg["members"]}
            self.leader = leader
            self.last_heartbeat = time.time()
            if self.uuid in members:
                self.role = REPLICA
                self.members = members
                self.view_num = msg["view"]
                self.say("ELECTED: new leader is {} ({}) - view {}".format(
                    short(leader["uuid"]), addr_of(leader), self.view_num))
            else:
                rejoin = True
        if was_leader:
            self.say("stepping down; redirecting clients to {}".format(addr_of(leader)))
            self.push_queue.put(("redirect_all", leader))
        if rejoin:
            self.begin_looking(leader)
            return
        self.forward_ring(msg)

    def sync_reply(self, msg):
        start = max(1, int(msg["from"]))
        with self.lock:
            entries = list(self.entries[start - 1:])
            entries += [self.holdback[s] for s in sorted(self.holdback) if s >= start]
            return {"type": "SYNC_REP", "uuid": self.uuid, "last": self.last_seq, "entries": entries,
                    "ready": self.role != LOOKING}


def main(argv=None):
    parser = argparse.ArgumentParser(description="SyncBoard replicated server")
    parser.add_argument("--ip", help="IP address to advertise (default: auto-detect)")
    parser.add_argument("--tcp-port", type=int, default=0, help="TCP port (default: random)")
    parser.add_argument("--udp-port", type=int, default=0, help="UDP data port (default: random)")
    parser.add_argument("--discovery-port", type=int, default=C.DISCOVERY_PORT)
    parser.add_argument("--seeds", help="comma separated IPs (or IP:port) for unicast discovery fallback")
    parser.add_argument("--drop", type=float, default=0.0,
                        help="probability of ignoring a received UPDATE/ACK/NACK (to demo retransmission)")
    args = parser.parse_args(argv)
    server = Server(args)
    server.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        server.say("stopped")
        sys.exit(0)


if __name__ == "__main__":
    main()
