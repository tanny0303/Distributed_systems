"""End-to-end test on one machine: real server processes + headless clients.

    python test_integration.py            # normal network
    python test_integration.py --drop 0.2 # servers ignore 20% of received UPDATE/ACK/NACK

Scenarios: discovery + election at start, replication to all clients, concurrent
conflicting edits (total order), leader crash -> LCR election + client failover +
idempotent retries, replica crash, server restart (state transfer), and a check
that every replica delivered the same sequence (same board fingerprint).
"""
import argparse
import os
import random
import re
import subprocess
import sys
import time

import common as C
from client import ClientNode

HERE = os.path.dirname(os.path.abspath(__file__))


class Cluster:
    def __init__(self, port, drop, logdir):
        self.port = port
        self.drop = drop
        self.logdir = logdir
        self.procs = {}       # name -> (Popen, logfile path)
        self.counter = 0

    def start(self):
        self.counter += 1
        name = "S{}".format(self.counter)
        path = os.path.join(self.logdir, name + ".log")
        handle = open(path, "w", encoding="utf-8")
        cmd = [sys.executable, "-u", os.path.join(HERE, "server.py"), "--discovery-port", str(self.port),
               "--ip", "127.0.0.1", "--seeds", "127.0.0.1"]
        if self.drop:
            cmd += ["--drop", str(self.drop)]
        proc = subprocess.Popen(cmd, stdout=handle, stderr=subprocess.STDOUT, cwd=HERE)
        self.procs[name] = (proc, path)
        return name

    def log(self, name):
        with open(self.procs[name][1], encoding="utf-8") as handle:
            return handle.read()

    def tcp_port(self, name):
        match = re.search(r"\(tcp (\d+),", self.log(name))
        return int(match.group(1)) if match else None

    def kill(self, name):
        proc = self.procs[name][0]
        proc.kill()          # TerminateProcess / SIGKILL: a real crash, no goodbye message
        proc.wait()

    def alive(self):
        return [n for n, (p, _) in self.procs.items() if p.poll() is None]

    def leader_name(self, client):
        leader = client.leader
        if not leader:
            return None
        for name in self.alive():
            if self.tcp_port(name) == leader["tcp"]:
                return name
        return None

    def last_digest(self, name):
        found = re.findall(r"DELIVER seq=(\d+) .*-> board (\w+)", self.log(name))
        snap = re.findall(r"snapshot up to seq (\d+) \(board (\w+)\)", self.log(name))
        best = max(found + snap, key=lambda t: int(t[0]), default=("0", None))
        return int(best[0]), best[1]

    def stop(self):
        for name in self.alive():
            self.kill(name)


def wait_for(cond, timeout, what):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return
        time.sleep(0.1)
    raise AssertionError("timed out waiting for: " + what)


def check(cond, text):
    print(("  PASS  " if cond else "  FAIL  ") + text, flush=True)
    if not cond:
        raise AssertionError(text)


def same_boards(*clients):
    boards = [c.cards() for c in clients]
    return all(b == boards[0] for b in boards)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--drop", type=float, default=0.0)
    parser.add_argument("--keep-logs", default=os.path.join(HERE, "test_logs"))
    args = parser.parse_args()
    os.makedirs(args.keep_logs, exist_ok=True)
    port = random.randint(52000, 59000)   # private discovery port: no clash with a running demo
    cluster = Cluster(port, args.drop, args.keep_logs)
    seeds = [("127.0.0.1", port)]
    clients = []
    try:
        print("1. start three servers -> discovery + election")
        cluster.start()
        time.sleep(4)
        cluster.start()
        cluster.start()
        a = ClientNode(seeds, port).start()
        b = ClientNode(seeds, port).start()
        clients += [a, b]
        wait_for(lambda: a.connected and b.connected, 20, "clients connected")
        time.sleep(2)  # let the join elections settle
        wait_for(lambda: a.connected and b.connected, 20, "clients connected after join election")
        check(cluster.leader_name(a) is not None, "clients found leader {}".format(cluster.leader_name(a)))

        print("2. replication of add / edit / move / delete")
        for title in ("Write report", "Prepare demo", "Fix bug"):
            res = a.wait_result(a.submit({"action": "add", "title": title}))
            check(res and res[0], "A: add '{}' -> {}".format(title, res))
        res = b.wait_result(b.submit({"action": "move", "id": 1, "status": "In Progress"}))
        check(res and res[0], "B: move #1 -> {}".format(res))
        res = b.wait_result(b.submit({"action": "edit", "id": 2, "title": "Prepare live demo"}))
        check(res and res[0], "B: edit #2 -> {}".format(res))
        wait_for(lambda: same_boards(a, b) and len(a.cards()) == 3, 10, "boards equal")
        check(True, "A and B show the same board: {}".format(a.cards()))

        print("3. concurrent conflicting edits (total order)")
        r1 = a.submit({"action": "move", "id": 3, "status": "Done"})
        r2 = b.submit({"action": "delete", "id": 3})
        res1, res2 = a.wait_result(r1), b.wait_result(r2)
        print("     A move #3 -> {}   B delete #3 -> {}".format(res1, res2))
        check(res2 and res2[0], "delete succeeded")
        wait_for(lambda: same_boards(a, b), 10, "boards equal after conflict")
        check(all(c["id"] != 3 for c in a.cards()), "card 3 is gone on both boards, boards identical")

        print("3b. burst of 10 concurrent updates from two clients (holdback queue / NACK under loss)")
        reqs = [(a, a.submit({"action": "add", "title": "burst A{}".format(i)})) for i in range(5)]
        reqs += [(b, b.submit({"action": "add", "title": "burst B{}".format(i)})) for i in range(5)]
        results = [c.wait_result(r, timeout=20) for c, r in reqs]
        check(all(r and r[0] for r in results), "all 10 burst updates committed")
        wait_for(lambda: same_boards(a, b), 10, "boards equal after burst")
        ids = [card["id"] for card in a.cards() if card["title"].startswith("burst")]
        for card_id in ids:
            a.submit({"action": "delete", "id": card_id})
        wait_for(lambda: not any(c["title"].startswith("burst") for c in b.cards()), 20, "burst cards deleted")
        check(same_boards(a, b), "both clients identical after burst + cleanup")

        print("4. leader crash -> failure detection, LCR election, client failover")
        old = cluster.leader_name(a)
        cluster.kill(old)
        print("     killed leader", old)
        req = a.submit({"action": "add", "title": "Added during failover"})  # pending until new leader
        res = a.wait_result(req, timeout=30)
        check(res and res[0], "request sent during failover committed exactly once: {}".format(res))
        wait_for(lambda: b.connected and same_boards(a, b), 20, "B reconnected")
        new = cluster.leader_name(a)
        check(new is not None and new != old, "new leader {} elected".format(new))
        titles = [c["title"] for c in a.cards()]
        check(titles.count("Added during failover") == 1, "no duplicate card after retry")
        check(len(a.cards()) == 3, "no committed card lost ({} cards)".format(len(a.cards())))

        print("5. replica crash")
        replica = [n for n in cluster.alive() if n != new][0]
        cluster.kill(replica)
        print("     killed replica", replica)
        res = b.wait_result(b.submit({"action": "add", "title": "After replica crash"}), timeout=20)
        check(res and res[0], "updates still commit after replica crash (view change): {}".format(res))

        print("6. restarted server joins and receives the board snapshot")
        joined = cluster.start()
        wait_for(lambda: "JOINED view" in cluster.log(joined), 20, "new server joined")
        check(True, "{} joined via discovery".format(joined))
        time.sleep(3)
        wait_for(lambda: a.connected and b.connected, 20, "clients connected")
        res = a.wait_result(a.submit({"action": "move", "id": 2, "status": "Done"}), timeout=20)
        check(res and res[0], "update after join: {}".format(res))
        wait_for(lambda: same_boards(a, b), 10, "boards equal")

        print("7. client crash + restart downloads full board")
        b.stop()
        c = ClientNode(seeds, port).start()
        clients.append(c)
        wait_for(lambda: c.connected, 15, "new client connected")
        wait_for(lambda: same_boards(a, c), 10, "restarted client has full board")
        check(True, "restarted client sees {} cards".format(len(c.cards())))

        print("8. every live replica delivered the same sequence")
        time.sleep(3)
        digests = {n: cluster.last_digest(n) for n in cluster.alive()}
        for name, value in digests.items():
            print("     {}: seq {} board {}".format(name, *value))
        check(len(set(digests.values())) == 1, "all replicas identical")
        print("\nALL SCENARIOS PASSED (server logs in {})".format(args.keep_logs))
    finally:
        for client in clients:
            client.stop()
        cluster.stop()


if __name__ == "__main__":
    main()
