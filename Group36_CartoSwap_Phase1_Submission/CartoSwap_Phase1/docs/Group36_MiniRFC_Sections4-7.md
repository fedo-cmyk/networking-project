## 4. Communication Procedures

4.1 Session start. A client sends INIT (payload: its UDP listen port, plus an optional requested peer ID) to the server on port 9000. The server answers PEER_LIST (the assigned ID and the endpoints of the other registered clients). INIT is repeated every 500 ms until a PEER_LIST arrives (at most 10 attempts), then every 1 s as a registry refresh so that late joiners and dead peers are noticed. When a new peer endpoint appears, the client sends it a full CHUNK_BITMAP at once.

4.2 Normal exchange. Each client first fetches its own 64-chunk seed slice from the rate-limited server (at most 2 seed requests in flight) and, in parallel, fetches other chunks from the peer that advertises them and has the best score (Section 5). At most 4 CHUNK_REQ are outstanding. Every 1 s the client sends PEER_HEARTBEAT (8-byte microsecond timestamp) to the server and to each peer; the receiver echoes the same payload with FLAG_REPLY and the sender measures RTT on its own clock. Every 750 ms a full 32-byte CHUNK_BITMAP is sent to each peer, and every 100 ms a delta bitmap (FLAG_DELTA) carrying only newly acquired chunks.

4.3 Error recovery. A CHUNK_REQ not answered within 500 ms is re-sent with FLAG_RETX, to an alternate peer when one advertises the chunk, otherwise to the server. A peer silent for 3 s is excluded until heard again. A chunk is abandoned only after 10 attempts, and a run only after 30 s.

4.4 Shutdown. After verifying the 256th chunk, the client assembles the map in chunk-ID order and sends MAP_COMPLETE (4-byte elapsed milliseconds) to the server and all peers. It repeats the announcement every 500 ms and keeps serving requests for up to 5 s, or until it has sent at least 3 announcements and heard completion from all 3 peers.

| Step | Sender -> Receiver | Message |
|---|---|---|
| 1 | Client -> Server | INIT(port, wanted id) |
| 2 | Server -> Client | PEER_LIST(id, peers) |
| 3 | Client <-> Peers | CHUNK_BITMAP full, then delta; PEER_HEARTBEAT and echo |
| 4 | Client -> Server or Peer | CHUNK_REQ(chunk) |
| 5 | Server or Peer -> Client | CHUNK_DATA(chunk, 48 bytes) |
| 6 | no reply in 500 ms | CHUNK_REQ again with FLAG_RETX |
| 7 | all 256 verified | MAP_COMPLETE(ms) to server and peers |

## 5. Reliability and Performance Features

5.1 Timers and estimators.

| Item | Value | Reason |
|---|---|---|
| Chunk retry timer | 500 ms fixed | The brief fixes the chunk time-to-live at 500 ms, so it is not adaptive |
| Attempts per chunk | 10 | Bounds work under heavy loss |
| Overall deadline | 30 s | Fails the run instead of hanging |
| Peer silence limit | 3 s | Detects a killed client |
| Heartbeat interval | 1 s | Cheap RTT and loss sampling |
| RTT estimate | srtt = 0.8 * srtt + 0.2 * sample | Smooths jitter |
| Loss estimate | loss = 0.8 * loss + 0.2 per unanswered probe, 0.8 * loss per reply | Reacts within a few probes |
| Peer score | srtt_ms + 500 * loss (lower is better) | Combines latency and reliability |

5.2 Retransmission and source choice. The best live peer that advertises the chunk is chosen by the lowest score. A repeated request prefers the peer with the fewest earlier attempts for that chunk. A live peer is retried once before the server is used, so the 48 kbps server budget is spent only as a last resort or after a 4 s grace period.

5.3 Duplicates and reordering. A CHUNK_DATA is accepted only from an endpoint that was asked for that chunk, only if its 48 bytes match the deterministic generator, and only the first copy is stored. Later copies increment duplicate_chunk_count. Replies that arrive out of order are accepted if the endpoint was requested, so reordering costs nothing.

5.4 Slow-peer avoidance (original mechanism). A peer is classified as slow when its smoothed RTT exceeds the best measured RTT by more than 30 ms. When a chunk is held only by slow peers, the fast clients split the work: with the sorted group of fast peer IDs (including itself), a client fetches the chunk only if chunk_id modulo group size equals its position. Other clients wait up to 3 s for a fast peer to obtain the chunk and then fetch it from that fast peer. This stops two fast clients from both pulling the same chunk across a delayed link, and it is what lets the unimpaired clients serve most peer traffic in the Asymmetric Delay scenario.

5.5 Server pacing. Every server datagram is paced to 6,000 bytes per second including 28 bytes of IP and UDP overhead (48 kbps). The server also answers a request for a chunk outside the requester's seed slice, at the same paced rate, which is the fallback used when a peer has disappeared.

## 6. Experimental Evaluation Plan

Each scenario runs 5 times in a fresh Linux network namespace (run_experiments.sh calls verify_client.py), so impairments never leak between runs. Each run starts the server and 4 clients on loopback, captures UDP traffic with tcpdump, and writes packet logs, per-client metric CSVs, raw RTT samples, a netem command list, queue counters and an acceptance record. aggregate.py reports min / median / max per metric and draws the plots. The Linux commands are listed in Appendix A. On Windows, Clumsy can add loss and delay for development, but grading runs use tc on Linux.

| Scenario | netem | Acceptance criterion |
|---|---|---|
| Baseline (LAN) | none | 100% completion under 5 s; server at most 50 kbps |
| Moderate Loss | loss 5% | map completes without corruption; duplicates at most 2% |
| Asymmetric Delay | delay 100ms 20ms on Clients 1 and 2 | Clients 3 and 4 serve more than 75% of peer chunk transfers |
| Peer Churn | SIGKILL Client 2 at 128 of 256 chunks | survivors finish without deadlock |

Metrics: completion_time_ms, p2p_transfer_ratio, duplicate_chunk_count, signaling_overhead_bytes and mean_rtt_ms_per_peer, as defined in CLIENT_METRICS.txt.

Results over 5 runs each (min / median / max; completion is the slowest client):

| Scenario | Runs passed | Completion ms | Duplicates % | P2P ratio | Server peak kbps |
|---|---|---|---|---|---|
| baseline | 5/5 | 4501 / 4592 / 4640 | 0.00 / 0.00 / 0.00 | 0.73 / 0.73 / 0.73 | 47.8 / 47.9 / 48.0 |
| moderate-loss | 5/5 | 6075 / 6373 / 7338 | 0.00 / 0.00 / 0.00 | 0.73 / 0.74 / 0.75 | 48.0 / 48.0 / 48.0 |
| asymmetric-delay | 5/5 | 8451 / 8518 / 8574 | 0.00 / 0.00 / 0.00 | 0.70 / 0.71 / 0.71 | 47.8 / 47.8 / 48.1 |
| peer-churn | 5/5 | 4895 / 5009 / 5019 | 0.00 / 0.00 / 0.00 | 0.66 / 0.66 / 0.67 | 47.8 / 47.9 / 48.1 |

Asymmetric Delay share of peer chunks served by Clients 3 and 4 (percent): 81.5 / 82.0 / 82.1

Variance. Baseline spread is small because the server pacer sets the pace and the loopback network adds almost nothing. Under 5% loss, a lost request or reply waits for the fixed 500 ms timer, so completion time varies by whole timer steps. Asymmetric Delay is slower than Baseline because every chunk served by Clients 1 and 2 pays about 100 ms plus jitter, and jitter changes the order in which chunks arrive. Peer Churn depends on exactly when Client 2 dies and which chunks only it held. Duplicates stay near zero because lost packets are never delivered twice and the 500 ms timer is longer than the loopback round trip.

## 7. Example Use Case Walkthrough

One Baseline run (evidence/baseline/run1). The server listens on UDP 9000 and the clients on 5001 to 5004. (1) Each client sends INIT and receives PEER_LIST within a few milliseconds. (2) Clients start requesting their 64 seed chunks from the server, which answers one CHUNK_DATA about every 15 ms because of the pacer. (3) As soon as a client holds new chunks, its delta bitmaps tell the other three, and they request those chunks from it directly, so peer-to-peer CHUNK_REQ and CHUNK_DATA traffic overlaps with the seeding. (4) Heartbeats every second give each client an RTT per peer. (5) When a client verifies all 256 chunks it sends MAP_COMPLETE and keeps answering requests until the others finish. The excerpt below is the start of the capture (tcpdump -nn -tttt):

```
2026-12-11 13:13:17.070043 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 16
2026-12-11 13:13:17.070183 IP 127.0.0.1.9000 > 127.0.0.1.5001: UDP, length 15
2026-12-11 13:13:17.070345 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.070381 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.070442 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.070451 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.070461 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 20
2026-12-11 13:13:17.077611 IP 127.0.0.1.9000 > 127.0.0.1.5001: UDP, length 62
2026-12-11 13:13:17.077765 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.092704 IP 127.0.0.1.9000 > 127.0.0.1.5001: UDP, length 62
2026-12-11 13:13:17.092872 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.107872 IP 127.0.0.1.9000 > 127.0.0.1.5001: UDP, length 62
2026-12-11 13:13:17.108039 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.110261 IP 127.0.0.1.5002 > 127.0.0.1.9000: UDP, length 16
2026-12-11 13:13:17.123012 IP 127.0.0.1.9000 > 127.0.0.1.5001: UDP, length 62
2026-12-11 13:13:17.123151 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.138156 IP 127.0.0.1.9000 > 127.0.0.1.5001: UDP, length 20
2026-12-11 13:13:17.146417 IP 127.0.0.1.9000 > 127.0.0.1.5001: UDP, length 62
2026-12-11 13:13:17.146629 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.161547 IP 127.0.0.1.9000 > 127.0.0.1.5001: UDP, length 62
2026-12-11 13:13:17.161763 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.176660 IP 127.0.0.1.9000 > 127.0.0.1.5001: UDP, length 62
2026-12-11 13:13:17.176862 IP 127.0.0.1.5001 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.191882 IP 127.0.0.1.9000 > 127.0.0.1.5002: UDP, length 23
2026-12-11 13:13:17.192089 IP 127.0.0.1.5002 > 127.0.0.1.5001: UDP, length 44
2026-12-11 13:13:17.192155 IP 127.0.0.1.5002 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.192169 IP 127.0.0.1.5002 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.192237 IP 127.0.0.1.5002 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.192246 IP 127.0.0.1.5002 > 127.0.0.1.9000: UDP, length 14
2026-12-11 13:13:17.192255 IP 127.0.0.1.5002 > 127.0.0.1.5001: UDP, length 44
```

## Appendix A. netem commands used (Linux)

```
## baseline
ip link set lo up
## moderate-loss
ip link set lo up
tc qdisc replace dev lo root netem loss 5%
## asymmetric-delay
ip link set lo up
tc qdisc replace dev lo root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
tc qdisc replace dev lo parent 1:3 handle 30: netem delay 100ms 20ms
tc filter add dev lo protocol ip parent 1: prio 1 u32 match ip protocol 17 0xff match ip sport 5001 0xffff flowid 1:3
tc filter add dev lo protocol ip parent 1: prio 1 u32 match ip protocol 17 0xff match ip sport 5002 0xffff flowid 1:3
## peer-churn
ip link set lo up
## cleanup (namespace is discarded after each run; on a real interface use:)
tc qdisc del dev <IF> root
```
