"""Election tests: a server crashes while its own election message is still in the ring.

The survivors must stop forwarding the dead server's message and elect one of themselves.
"""
import argparse
import socket
import time
import unittest

import common as C
from server import LEADER, REPLICA, Server


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class CrashedOriginatorTests(unittest.TestCase):
    def setUp(self):
        discovery_port = free_port()
        self.servers = []
        for name in ("a", "b"):
            server = Server(argparse.Namespace(ip="127.0.0.1", tcp_port=0, udp_port=0, drop=0.0,
                                               discovery_port=discovery_port, seeds=None))
            server.uuid = server.me["uuid"] = name * 8
            server.targets = []      # no broadcasts: the test sets up the group itself
            self.servers.append(server)
        # The crashed server has the highest UUID, and nothing listens on its port any more.
        self.dead = {"uuid": "f" * 8, "ip": "127.0.0.1", "tcp": free_port(), "udp": free_port()}
        self.members = [server.me for server in self.servers] + [self.dead]
        for server in self.servers:
            server.role = REPLICA
            server.members = {info["uuid"]: info for info in self.members}
            server.last_heartbeat = time.time()
            for loop in (server.tcp_loop, server.heartbeat_loop, server.monitor_loop):
                server.spawn(loop)
            server.spawn(server.udp_loop, server.udp_sock)

    def tearDown(self):
        for server in self.servers:
            server.running = False
            for sock in (server.tcp_sock, server.udp_sock, server.disc_sock):
                sock.close()

    def assert_survivor_elected(self, timeout=15.0):
        a, b = self.servers
        deadline = time.time() + timeout
        while time.time() < deadline:
            # b has the higher UUID of the two survivors, so it must win.
            if (b.role == LEADER and not b.paused and a.role == REPLICA
                    and a.leader and a.leader["uuid"] == b.uuid
                    and set(a.members) == set(b.members) == {a.uuid, b.uuid}):
                return
            time.sleep(0.05)
        self.fail("no new leader: a is {}, b is {}".format(a.role, b.role))

    def test_strongest_candidate_crashes_during_election(self):
        C.tcp_request("127.0.0.1", self.servers[0].me["tcp"], {
            "type": "ELECTION", "id": "election-1", "uuid": self.dead["uuid"],
            "cand": [0, self.dead["uuid"]], "cand_info": self.dead})
        self.assert_survivor_elected()

    def test_new_leader_crashes_while_announcing_its_win(self):
        C.tcp_request("127.0.0.1", self.servers[0].me["tcp"], {
            "type": "ELECTED", "id": "elected-1", "uuid": self.dead["uuid"],
            "leader": self.dead, "view": 5, "members": self.members})
        self.assert_survivor_elected()


if __name__ == "__main__":
    unittest.main()
