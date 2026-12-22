"""Tests for the ordered multicast: IP multicast, order per client, commit after a takeover."""
import argparse
import socket
import time
import unittest

import common as C
from board import Board
from server import LEADER, REPLICA, ClientSession, Server


def add(title):
    return {"action": "add", "title": title}


class MulticastTests(unittest.TestCase):
    def setUp(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1", 0))
            discovery_port = sock.getsockname()[1]
        self.servers = []
        for name in ("a", "b", "c"):
            server = Server(argparse.Namespace(ip="127.0.0.1", tcp_port=0, udp_port=0, drop=0.0,
                                               discovery_port=discovery_port, seeds=None))
            server.uuid = server.me["uuid"] = name * 8
            server.targets = []      # no broadcasts: the test sets up the group itself
            self.servers.append(server)
        self.leader = self.servers[2]
        for server in self.servers:
            server.members = {s.uuid: s.me for s in self.servers}
            server.role = REPLICA
            server.leader = self.leader.me
            server.last_heartbeat = time.time()
        self.sockets = []

    def tearDown(self):
        for server in self.servers:
            server.running = False
            for sock in (server.tcp_sock, server.udp_sock, server.disc_sock, server.mcast_sock):
                if sock:
                    sock.close()
        for sock in self.sockets:
            sock.close()

    def connect(self, server, client_id="client-1"):
        """A client connection of which the test reads the other end."""
        ours, theirs = socket.socketpair()
        self.sockets += [ours, theirs]
        ours.settimeout(5.0)
        session = ClientSession(theirs, ("test", 0), client_id)
        server.sessions[client_id] = session
        return session, ours

    def wait_for(self, cond, what, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if cond():
                return
            time.sleep(0.02)
        self.fail("timed out waiting for: " + what)

    def titles(self, server):
        return [entry["op"]["title"] for entry in server.entries]

    def test_one_multicast_datagram_reaches_every_replica(self):
        self.leader.role = LEADER
        unicast = []
        self.leader.send_udp = lambda info, msg: unicast.append(msg)
        for server in self.servers:
            server.spawn(server.udp_loop, server.mcast_sock)
            server.spawn(server.udp_loop, server.udp_sock)
        session, _ = self.connect(self.leader)
        self.leader.on_client_op(session, {"req": 1, "op": add("x")})
        self.wait_for(lambda: self.leader.commit_index == 1, "both replicas to ACK the multicast")
        self.assertEqual([self.titles(s) for s in self.servers], [["x"]] * 3)
        self.assertEqual(unicast, [])

    def test_requests_sent_during_an_election_keep_their_order(self):
        leader = self.leader
        leader.role = LEADER
        leader.members = {leader.uuid: leader.me}
        session, _ = self.connect(leader)
        leader.paused = True
        for req in (1, 2):
            leader.on_client_op(session, {"req": req, "op": add(str(req))})
        self.assertEqual(leader.entries, [])
        with leader.lock:
            leader.resume_ops()
        leader.on_client_op(session, {"req": 3, "op": add("3")})
        self.assertEqual(self.titles(leader), ["1", "2", "3"])

    def test_refused_request_is_not_applied_after_a_later_one(self):
        leader = self.leader
        leader.role = LEADER
        leader.members = {leader.uuid: leader.me}
        session, _ = self.connect(leader)
        edit = {"req": 1, "op": {"action": "edit", "id": 1, "title": "late"}}
        leader.on_client_op(session, edit)                       # refused: no card 1 yet
        leader.on_client_op(session, {"req": 2, "op": add("x")})
        leader.on_client_op(session, edit)                       # sent again on this leader
        leader.rejected = {}                                     # ... and on one that took over
        leader.on_client_op(session, edit)
        self.assertEqual(self.titles(leader), ["x"])

    def test_new_leader_commits_only_after_replicas_have_the_update(self):
        a, b, leader = self.servers
        for seq in (1, 2):
            entry = {"seq": seq, "op": add(str(seq)), "client": "client-1", "req": seq}
            leader.deliver(entry)
            if seq == 1:
                a.deliver(entry)
                b.deliver(entry)
        for server in (a, b):        # they answer SYNC_REQ but do not see heartbeats yet
            server.spawn(server.tcp_loop)
        leader.participant = True
        leader.become_leader()
        self.assertEqual((leader.last_seq, leader.commit_index), (2, 1))

        # A client that connects now sees only the committed update.
        while not leader.push_queue.empty():
            leader.push_queue.get()  # the redirect of clients that were connected before the takeover
        session, client = self.connect(leader, "client-2")
        leader.spawn(leader.push_loop)
        leader.push_queue.put(("hello", session))
        msg = C.recv_frame(client)
        self.assertEqual((msg["type"], msg["seq"]), ("SNAPSHOT", 1))
        self.assertEqual([c["title"] for c in Board.from_dict(msg["board"]).card_list()], ["1"])

        # Once the replicas are reachable they fetch update 2, and it is committed.
        for server in self.servers:
            server.spawn(server.udp_loop, server.udp_sock)
        leader.spawn(leader.heartbeat_loop)
        self.wait_for(lambda: leader.commit_index == 2, "update 2 to be committed")
        self.assertEqual([a.last_seq, b.last_seq], [2, 2])
        event = C.recv_frame(client)
        self.assertEqual((event["type"], event["seq"]), ("EVENT", 2))


if __name__ == "__main__":
    unittest.main()
