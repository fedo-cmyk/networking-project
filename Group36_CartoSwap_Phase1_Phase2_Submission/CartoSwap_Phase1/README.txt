CartoSwap/1 - P2P-CASP (Project 1) - Group 36 - CSE361 Computer Networks, Fall 2026 - PHASE 2

Team
  Razan Mohamed Mahmoud Ahmed Mohamed ElBanna - 24P0001
  Fahd Khaled Mohamed Hassan Khataan - 24P0073
  Omar Ahmed Mohamed Ali Hanfy Kohla - 24P0086
  Ali Mohammad Ali Ibrahim Mandour - 24P0115
  Farah Khaled Ahmed Hussein - 24P0123

WHAT IS IN PHASE 2
  Full 4-client peer-to-peer map exchange over UDP: INIT / PEER_LIST, PEER_HEARTBEAT (RTT + loss),
  CHUNK_BITMAP (full + delta), CHUNK_REQ / CHUNK_DATA, MAP_COMPLETE (elapsed ms + 16-byte map digest that
  the server validates). Rate-limited seeder (6,000 B/s = 48 kbps incl. IP/UDP), RTT/loss-based peer
  selection, 500 ms chunk TTL with retransmission to an alternate peer, duplicate suppression, peer-churn
  handling (silent peer excluded after 3 s, its chunks re-routed or fetched from the server).

REQUIREMENTS
  Python 3.9+, standard library only (matplotlib only for the plots). Linux/macOS/Windows for running.
  The netem experiments need Linux (tc, tcpdump, unshare): use Docker/WSL2, see below.

FILES
  protocol.py  header, message types, payload helpers, bitmap, chunk generator, packet log
  server.py    UDP tracker + rate-limited seeder + MAP_COMPLETE validator (UDP 9000)
  client.py    client; --full-map = Phase 2 behaviour (Phase 1 seed-only mode still available)
  peer.py      peer state, bitmaps, heartbeats/RTT, uploads
  scheduler.py source selection, request window, retries
  metrics.py   per-client metrics (completion_time_ms, p2p_transfer_ratio, duplicate_chunk_count,
               signaling_overhead_*, mean_rtt_per_peer)   - definitions in CLIENT_METRICS.txt
  verify_client.py   runs one scenario (server + 4 clients + tcpdump + netem) in a fresh network namespace
  run_experiments.sh runs every scenario 5 times and calls aggregate.py
  aggregate.py       min/median/max tables, plots, evidence/rfc_results_table.txt
  test_client.py     unit tests (python -m unittest -v test_client)
  run_baseline.py    Phase 1 seed-only baseline (kept, still works)
  docs/              Mini-RFC (sections 1-3 and 4-7)

RUN ON LINUX (or WSL2 / Docker, see the next section)
  sudo apt install iproute2 tcpdump python3 python3-matplotlib
  bash run_experiments.sh                         # 5 scenarios x 5 runs, then aggregate
  RUNS=1 SCENARIOS=baseline bash run_experiments.sh   # quick test

RUN WITH DOCKER (from this folder; works from Windows PowerShell, macOS and Linux)
  docker run --rm --privileged -v "${PWD}:/work" -w /work python:3.12-bookworm bash -c "apt-get update -qq && apt-get install -y -qq iproute2 tcpdump >/dev/null && pip install -q matplotlib && bash run_experiments.sh"

DESKTOP GUI (local demo)
  python gui.py

  Select Baseline LAN or Peer churn, then click Start transfer. Both modes
  launch a local tracker and four clients. Baseline LAN expects all four
  clients to complete. Peer churn disconnects Client 2 at 128 verified chunks
  and expects the three remaining clients to complete. Change the scenario
  between runs and use Run again to start another transfer.
  Select a peer and click a chunk to see where it came from. Peer results
  show transfer time, duplicate count, signaling bytes and RTT. The activity
  panel tracks retries, server fallback packets and peak server rate.
  Run files opens the temporary run directory with packet logs, JSON/CSV
  metrics, and reconstructed maps. Stop ends the active local demo.
  The GUI requires Python with Tk support (python3-tk on Ubuntu).

RUN BY HAND (no netem)
  python server.py
  python client.py 1 --full-map --request-peer-id     (then 2, 3, 4 in other terminals)
  Options: --server-host <ip> for several computers, --log-dir, --output-dir.

NETEM COMMANDS (interface lo inside a throw-away network namespace; seed 361 makes the randomness repeatable)
  baseline            ip link set lo up
  moderate-loss       tc qdisc replace dev lo root netem loss 5% seed 361
  asymmetric-delay    tc qdisc replace dev lo root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
                      tc qdisc replace dev lo parent 1:3 handle 30: netem delay 100ms 20ms seed 361
                      tc filter add dev lo protocol ip parent 1: prio 1 u32 match ip protocol 17 0xff match ip sport 5001 0xffff flowid 1:3
                      tc filter add dev lo protocol ip parent 1: prio 1 u32 match ip protocol 17 0xff match ip sport 5002 0xffff flowid 1:3
  peer-churn          no netem; Client 2 is SIGKILLed after it holds 128 of 256 chunks
  duplicate-reorder   same prio/filter setup as asymmetric-delay, on sport 5001-5004, with
                      netem delay 10ms reorder 25% 50% duplicate 5% seed 361
  Remove netem on a real interface: sudo tc qdisc del dev <IF> root   (namespaces are discarded after each run)
  The exact commands of every run are saved in evidence/<scenario>/runN/netem_commands.txt
  (a '# seed not supported' line there means the local iproute2 rejected 'seed' and the run was unseeded).

OUTPUT (evidence/)
  <scenario>/runN/pcaps/cartoswap.pcap        tcpdump capture of every run
  <scenario>/runN/logs/*_packets.csv          every packet sent/received with timestamp, type, seq, flags, bytes
  <scenario>/runN/results/*_metrics.csv, *_rtt.csv, measurements.csv, acceptance.json
  <scenario>/runN/pcap_excerpt.txt, netem_commands.txt; peer-churn: churn_excerpt.txt
  per_run.csv, summary.csv (min/median/max), plot_*.png, rfc_results_table.txt, environment.txt, netem_commands_all.txt
  Server rate is checked twice: from the server's own send log and from the pcap (IP+UDP bytes).
