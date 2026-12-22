# SyncBoard: a fault-tolerant replicated Kanban board with totally ordered real-time updates

Group 25 (Distributed Systems I). SyncBoard is a collaborative Kanban board (To Do / In Progress / Done).
Users on different laptops add, edit, move and delete cards and see each other's changes immediately.
The board is stored on a group of replicated servers that find each other automatically, elect a leader
that orders every update, and keep running when a server or a client crashes.

Everything is built directly on Python's `socket` module: no HTTP, RPC framework or middleware.
Only the standard library is used (Python 3.8+, Tkinter for the GUI).

## Files

| File | What it does |
|---|---|
| `server.py` | One server replica: discovery, LCR election, heartbeats/failure detection, sequencer, reliable total-order multicast, client sessions |
| `client.py` | Client network layer (leader discovery, TCP session, retries, failover) + `--cli` text interface |
| `task_board_ui.py` | Tkinter GUI (adapted from the original Task Board UI) |
| `board.py` | Deterministic board state machine (adapted from the original `TaskBoard`) |
| `common.py` | Constants (timeouts, ports), length-prefixed JSON framing, UDP/broadcast helpers |
| `test_board.py` | Unit tests for the board |
| `test_election.py` | Election tests: a server crashes while its own election message is still in the ring |
| `test_multicast.py` | Tests for IP multicast, the order of one client's requests, and commit after a takeover |
| `test_integration.py` | End-to-end test: real server processes, crashes, election, failover |
| `start_local.ps1` | Opens 3 server windows + 2 GUI clients on one Windows laptop |
| `seeds.example.txt` | Template for the unicast discovery fallback list |

## How it works (short)

* **Discovery (UDP broadcast, port 50000).** A new server broadcasts `HELLO(UUID, IP, ports)`. If a leader
  exists it adds the server to the group view, multicasts the new view and sends it the board snapshot + log
  over TCP. Clients broadcast `WHO_IS_LEADER`; any server answers with the leader's TCP address. The leader
  re-announces itself every 2 s. If broadcast is blocked, the same messages are sent by unicast to the IPs in
  `--seeds` / `seeds.txt` / `$SYNCBOARD_SEEDS`.
* **Identity.** Every server makes a UUID4 at start-up (IP:port is not unique: DHCP, several servers per laptop).
* **Election (LeLann-Chang-Roberts).** The ring is ordered by IP:port. Candidates are compared as
  `(last delivered seq, UUID)`, so the most up-to-date server wins and no committed update is lost. Election
  runs at system start, when a new server joins, and when the leader fails. Dead ring neighbours are skipped.
  Every ring message has an id; a server drops one it has already seen, so a message whose sender crashed cannot
  circulate forever and the survivors time out and elect again.
  The winner fetches any updates it is missing from the others (`SYNC_REQ`) before it starts serving.
* **Heartbeats.** Leader to every replica: UDP `HEARTBEAT` every 1 s (carries the view and last seq), replica
  answers `HEARTBEAT_ACK`. A replica that misses 3 heartbeats suspects the leader and starts an election. The
  leader removes a replica after 3 missed ACKs (or 5 unanswered retransmissions) and multicasts the new view.
  Client and leader exchange `PING/PONG` over TCP every 2 s; a closed connection or 2 missed PONGs = failure.
* **Reliable total-order multicast.** The leader is the sequencer: it gives each client operation the next
  global seq and sends `UPDATE(view, seq, op)` once to the IP multicast group `239.1.2.3:5007`, which every
  server has joined (TTL 1, so it stays on the local network). Replicas put out-of-order messages
  in a **holdback queue**, deliver strictly in seq order, send cumulative `ACK`, and `NACK(from seq)` on a gap.
  Missing updates are resent by UDP unicast to the replica that needs them: on a NACK, and every 0.5 s while an
  update is unacknowledged (up to 5 times). If a network blocks multicast, updates still arrive this way, but
  each takes up to about 0.5 s longer. Heartbeats carry the last seq, so
  even a lost last update is detected. When **all** live replicas ACKed, the leader commits, answers the
  client and pushes the update to all clients over TCP. A new leader follows the same rule: updates that some
  replica does not have yet stay uncommitted, and hidden from clients, until that replica has ACKed them.
* **Idempotent retries.** Every client request is tagged `(client UUID, request no.)`. After a failover the
  client re-sends unanswered requests to the new leader; a request that is already in the log is answered
  from the log instead of being applied twice.
* **Order per client.** Requests of one client are applied in the order it sent them. While an election runs, the
  leader holds new requests in a queue and sequences them afterwards in arrival order. After a reconnect the client
  first re-sends its unanswered requests, then sends new ones.
* **Concurrency.** Each server runs threads for the TCP accept loop (+ one per client), the UDP data and
  discovery listeners, heartbeat sender, failure detector, retransmission timer and a client-push thread. One
  lock protects board, log, holdback queue and view. The GUI thread reads a queue filled by the network thread.

Every server prints what it does, for example:

```
12:00:03.120 [bdc15954 REPLICA] DELIVER seq=4 MOVE #1 -> In Progress (client cc9f841c req 1) -> board 8191d905
```

The `board xxxxxxxx` value is a fingerprint of the whole board. **Replicas that delivered the same sequence
show the same fingerprint**, which is an easy way to show consistency in the demo.

## Requirements and set-up

* Python 3.8 or newer on every laptop (`python --version`). No `pip install` is needed.
* The same code folder on every laptop (clone the repo or copy the folder).
* Windows: the first time `python server.py` runs, Windows Firewall asks for access. Tick **Private** (and
  **Public** if the hotspot network is marked public) and click *Allow*. If you missed the prompt, run once in
  an **administrator** PowerShell:

```powershell
New-NetFirewallRule -DisplayName "SyncBoard python" -Direction Inbound -Program (Get-Command python).Source -Action Allow -Profile Any
```

* macOS: allow incoming connections for Python when asked (System Settings > Network > Firewall).

---

## Part A: test everything on one laptop

### A1. Automated tests (about 1 minute)

```powershell
python -m unittest test_board test_election test_multicast -v
```

```powershell
python test_integration.py
```

```powershell
python test_integration.py --drop 0.2
```

`test_integration.py` starts real server processes on a private discovery port, connects two headless clients
and runs these scenarios, printing PASS/FAIL for each:

1. three servers start, discover each other and elect a leader; clients find the leader
2. add / edit / move / delete replicate to both clients
3. conflicting concurrent edits (A moves card 3 while B deletes it): both boards end identical
4. a burst of 10 concurrent updates from two clients (with `--drop` this exercises holdback queue and NACKs)
5. the leader is killed: replicas detect it, run LCR, the new leader takes over, a request sent during the
   failover is committed exactly once and no committed card is lost
6. a replica is killed: it is removed from the view, updates still commit
7. a new server joins: it gets the snapshot via discovery/state transfer
8. a client is replaced by a new one: it downloads the full board
9. all live replicas have the same last seq and the same board fingerprint

Server logs of the last run are kept in `test_logs/`.

### A2. Manual demo on one laptop

Open 3 terminals in this folder for servers. Start the first, wait until it says `LEADER of view 1`, then
start the other two:

```powershell
python server.py
```

Then start two or more clients, GUI or text:

```powershell
python client.py
```

```powershell
python client.py --cli
```

(`start_local.ps1` does all of this in one go: `powershell -ExecutionPolicy Bypass -File .\start_local.ps1`.)

Now try each scenario and watch the server windows:

| # | Do this | You should see |
|---|---|---|
| 1 | Start servers as above | first server: `ELECTION started (system start ...)`, `LEADER of view 1`. Each new one: `JOINED view N as replica`, the leader logs `JOIN: server ... added` and `ELECTION started (new server ... joined)`; the server with the highest (seq, UUID) becomes leader and the others log `ELECTED: new leader is ...` |
| 2 | Add a card in client 1 | it appears in all clients at once; every server logs `DELIVER seq=1 ADD ...` with the **same** board fingerprint; the leader logs `COMMIT seq=1 (all replicas ACKed)` |
| 3 | In client 1 select a card and click *Move* while client 2 deletes the same card (or type `move 3 done` and `del 3` quickly in two `--cli` clients) | one is sequenced first; the other is rejected ("Card 3 does not exist"); both boards are identical |
| 4 | Close the **leader's** server window (or Ctrl+C / kill it) | within ~3 s replicas log `LEADER ... SUSPECTED: missed 3 heartbeats`, then `ELECTION started (leader failure)`, the ring messages, `won the election` / `ELECTED: new leader`. Clients show "Not connected - looking for the leader" for a few seconds and then reconnect. Cards are all still there. Anything you added while the leader was down appears once (not twice) |
| 5 | Close a **replica** window | the leader logs `VIEW CHANGE: removed ... (missed 3 heartbeat ACKs)`; editing continues normally |
| 6 | Start `python server.py` again | it logs `JOINED view ... snapshot up to seq N` with the same board fingerprint as the others |
| 7 | Close a client and start it again | the leader logs `CLIENT ... session closed`; the restarted client shows the full board |
| 8 | Restart all servers with `python server.py --drop 0.3` and add several cards quickly from two clients | `(simulated loss) dropped UPDATE ...`, `HOLDBACK seq=7 (waiting for seq 6) -> NACK`, `NACK from ... -> resending`, `RETRANSMIT seq ...`; boards still identical |

---

## Part B: demo on two (or more) laptops

eduroam blocks broadcast and peer-to-peer traffic, so use your own network.

1. **Network.** Turn on a hotspot on one laptop (Windows: Settings > Network & Internet > Mobile hotspot) or a
   phone, and connect the other laptop(s) to it. A phone hotspot works too, as long as it does not isolate
   clients (if nothing is discovered at all, try a laptop hotspot).
2. **Firewall.** Allow Python through the firewall on every laptop (see *Requirements* above).
3. **Find each laptop's IP** (`ipconfig` on Windows, look at the hotspot/Wi-Fi adapter; `ipconfig getifaddr en0`
   on macOS). On a Windows hotspot the host is usually `192.168.137.1`.
4. **Check the code picks the right IP.** The server prints `SyncBoard server <uuid> at <IP>` at start-up. If
   that is not the hotspot IP (e.g. a VirtualBox/VPN adapter), pass it explicitly: `python server.py --ip 192.168.137.1`.
5. **Start the servers.** Laptop 1: `python server.py` and wait for `LEADER of view 1`. Laptop 2:
   `python server.py` (this one joins over the network). Optionally a second server on laptop 1, to show
   several servers per machine, as in the architecture diagram.
6. **Start the clients.** Laptop 1: `python client.py`. Laptop 2: `python client.py` (and a second one,
   `python client.py --cli`, if you like). Clients need no IP configuration.
7. **If discovery fails** (servers on laptop 2 never log `JOINED`, or clients stay at "looking for the
   leader"), broadcast is blocked. Use the unicast fallback on every laptop by listing the *other* laptops' IPs:

```powershell
python server.py --seeds 192.168.137.1,192.168.137.25
```

```powershell
python client.py --seeds 192.168.137.1,192.168.137.25
```

   or copy `seeds.example.txt` to `seeds.txt` and put the IPs in it (then no flag is needed).

8. **Run the scenarios from A2 across the laptops.** The most convincing order for the demo:
   * add/move cards on laptop 2 and show they appear on laptop 1 (and the same fingerprints in every server log)
   * concurrent conflicting edit from the two laptops
   * kill the leader (wherever it is) and show election + client failover; then add a card on the other laptop
   * kill a replica, restart it, show it catches up with a snapshot
   * optional: restart servers with `--drop 0.3` to show NACK / holdback / retransmission

## Command-line options

`server.py`: `--ip` advertised IP (auto-detected by default), `--tcp-port`, `--udp-port` (random by default),
`--discovery-port` (default 50000, must match on all nodes), `--seeds` (unicast fallback list),
`--drop P` (ignore received UPDATE/ACK/NACK datagrams with probability P, for demonstrating reliability).

`client.py`: `--cli` (text interface), `--seeds`, `--discovery-port`, `-v` (log connection events).

CLI commands: `add <title>`, `edit <id> <title>`, `move <id> todo|progress|done`, `del <id>`, `show`, `quit`.

## Message reference

| Channel | Messages |
|---|---|
| UDP broadcast / seeds (port 50000) | `HELLO`, `WHO_IS_LEADER`, `LEADER_ANNOUNCE` |
| UDP multicast (239.1.2.3, port 5007) | `UPDATE` (first transmission) |
| UDP server data port | `WELCOME`, `HELLO_REPLY`, `LEADER_IS`, `HEARTBEAT` (with view), `HEARTBEAT_ACK`, `UPDATE` (resent), `ACK`, `NACK`, `REJOIN` |
| TCP server to server (short connections) | `ELECTION`, `ELECTED`, `SNAPSHOT` / `SNAPSHOT_OK`, `SYNC_REQ` / `SYNC_REP` |
| TCP client to leader (one long connection) | client sends `CLIENT_HELLO`, `OP(req, op)`, `PING`, `GET_SNAPSHOT`; leader sends `SNAPSHOT`, `EVENT(seq, op)`, `OP_RESULT`, `REDIRECT`, `PONG` |

TCP frames are a 4-byte big-endian length followed by UTF-8 JSON.

## Known limitations

* Crash faults and message omission are tolerated; Byzantine faults are not.
* In a real network partition both halves can elect a leader. When they can hear each other again, the leader
  with the lower `(seq, UUID)` steps down and rejoins with a snapshot, so updates made only on that side are lost.
* Because an election also runs when a server joins, leadership can move to the newly joined server (if its
  UUID is higher); clients are redirected automatically.
* The board lives in memory only: if *every* server crashes, the board is gone.
