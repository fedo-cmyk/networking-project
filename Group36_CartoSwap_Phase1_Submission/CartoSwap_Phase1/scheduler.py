import random
from collections import namedtuple
import protocol as p

WINDOW = 16              # max requests in flight to all peers together
PER_PEER_WINDOW = 6      # max requests in flight to one peer
SERVER_WINDOW = 3        # max requests in flight to the server (it is slow: 50 kbps)
SLOW_FACTOR = 1.5        # a peer is "slow" if score > best_score * SLOW_FACTOR + SLOW_MARGIN
SLOW_MARGIN = 20.0       # in score units (ms); stops tiny LAN differences from counting
SLOW_PEER_WINDOW = 1     # max requests in flight to a slow peer
PATIENCE = 1.0           # how long we wait for a fast peer to get a chunk before fetching another client's share from a slow peer
CHOKE_AFTER = 3          # timeouts in a row before we stop asking a peer for a while
CHOKE_TIME = 1.0         # how long we stop asking it (seconds)
FALLBACK_AFTER = 2.0     # wait this long for a missing owner before asking the server
STALL_AFTER = 3.0        # no new chunk for this long -> the server may be asked for anything

# what the client has to send
Request = namedtuple("Request", "chunk_id peer_id retx")
# one request that is waiting for its answer
Pending = namedtuple("Pending", "peer_id sent expires")

NEW = "new"
DUPLICATE = "duplicate"
CORRUPT = "corrupt"
INVALID = "invalid"

def owner_of(chunk_id):
    return chunk_id // p.SLICE_SIZE + 1   #the client with slice containing this chunk


class Scheduler:
    def __init__(self, peer_table, my_id, clock=None, seed=None, start_time=None,
                 window=WINDOW, per_peer_window=PER_PEER_WINDOW,
                 server_window=SERVER_WINDOW, ttl=p.CHUNK_TTL, max_attempts=None):
        if not 1 <= my_id <= p.NUM_CLIENTS:
            raise ValueError("my_id must be 1..%d" % p.NUM_CLIENTS)
        self.table = peer_table
        self.my_id = my_id
        self.now = clock or p.now
        self.rng = random.Random(my_id if seed is None else seed)
        self.window = window
        self.per_peer_window = per_peer_window
        self.server_window = server_window
        self.ttl = ttl
        self.max_attempts = max_attempts

        self.have = {}                    # chunk_id 48 bytes
        self.pending = {}                 # chunk_id Pending
        self.tried = {}                   # chunk_id peers that already failed for it
        self.requested = {}               # chunk_id -> endpoints asked for it
        self.attempt_counts = {}          # chunk_id -> total sends
        self.first_seen = {}              # chunk_id when a peer first had it
        self.timeouts_in_row = {}         # peer_id count
        self.choked_until = {}            # peer_id time

        self.start_time = self.now() if start_time is None else start_time
        self.last_progress = self.start_time
        self.completed_at = None

        self.stats = dict(chunks_from_peers=0, chunks_from_server=0,
                          duplicate_chunk_count=0, corrupt_chunks=0,
                          requests_sent=0, retransmissions=0, timeouts=0)
        self.served_by = {}               # peer_id useful chunks it gave us

    #STATE
    
    def done(self):
        return len(self.have) == p.NUM_CHUNKS

    def missing(self):
        return [c for c in range(p.NUM_CHUNKS) if c not in self.have]

    def bitmap(self):   #32 byte payload
        return p.bitmap_pack(self.have)

    def get_chunk(self, chunk_id):  #the answer
        return self.have.get(chunk_id)

    def assemble(self):     #the whole map
        if not self.done():
            raise RuntimeError("map is not complete")
        return b"".join(self.have[c] for c in range(p.NUM_CHUNKS))

    #SEEDING

    def next_requests(self):    #expire old requests, fill the free slots, get the files needed to sent
        t = self.now()
        self._expire(t)
        if self.done():
            return []

        in_flight = {}                    # peer_id -> number of pending requests
        for pend in self.pending.values():
            in_flight[pend.peer_id] = in_flight.get(pend.peer_id, 0) + 1

        peers = [pid for pid in self.table.alive_peers() if pid != p.SERVER_ID]
        limits = self._peer_limits(peers, t)

        # sort the missing chunks: the ones a good peer has, then the rarest ones
        candidates = []
        server_only = []
        for cid in self.missing():
            if cid in self.pending:
                continue
            holders = [pid for pid in peers if self.table.has_chunk(pid, cid)]
            if holders:
                seen = self.first_seen.setdefault(cid, t)
                if (t - seen < PATIENCE and self._only_slow(holders, limits)
                        and not self._my_share(cid, peers, limits)):
                    continue              # let a fast peer fetch it, then take it from there
                best = min(self.table.score(pid) for pid in holders)
                key = (self._score_band(best), len(holders), self.rng.random())
                candidates.append((key, cid))
            elif self._server_allowed(cid, t):
                server_only.append(cid)
        candidates.sort()

        out = []

        # peers
        peer_flight = sum(n for pid, n in in_flight.items() if pid != p.SERVER_ID)
        for _, cid in candidates:
            if peer_flight >= self.window:
                break
            peer = self._pick_peer(cid, in_flight, limits)
            if peer is None:
                continue
            out.append(self._send(cid, peer, t))
            in_flight[peer] = in_flight.get(peer, 0) + 1
            peer_flight += 1

        # the server
        server_only.sort(key=lambda c: (owner_of(c) != self.my_id, c))
        for cid in server_only:
            if in_flight.get(p.SERVER_ID, 0) >= self.server_window:
                break
            out.append(self._send(cid, p.SERVER_ID, t))
            in_flight[p.SERVER_ID] = in_flight.get(p.SERVER_ID, 0) + 1
        return out

    
    
    def next_deadline(self):    
        return min((x.expires for x in self.pending.values()), default=None)

    def _send(self, cid, peer_id, t):
        attempts = self.attempt_counts.get(cid, 0)
        if self.max_attempts is not None and attempts >= self.max_attempts:
            raise TimeoutError(f"chunk {cid} missing after {attempts} attempts")
        self.attempt_counts[cid] = attempts + 1
        self.requested.setdefault(cid, set()).add(self._source(peer_id))
        retx = attempts > 0
        self.pending[cid] = Pending(peer_id, t, t + self.ttl)
        self.stats["requests_sent"] += 1
        if retx:
            self.stats["retransmissions"] += 1
        return Request(cid, peer_id, retx)

    def _source(self, peer_id):
        if peer_id == p.SERVER_ID:
            return p.SERVER_ID
        return peer_id, self.table.addr_of(peer_id)

    @staticmethod
    def _score_band(score):     # group similar scores together
        return int(score // SLOW_MARGIN)

    def _peer_limits(self, peers, t):   # requests the peer have right now
        usable = [pid for pid in peers if t >= self.choked_until.get(pid, 0)]
        if not usable:
            return {}
        best = min(self.table.score(pid) for pid in usable)
        slow_limit = best * SLOW_FACTOR + SLOW_MARGIN
        return {pid: SLOW_PEER_WINDOW if self.table.score(pid) > slow_limit
                else self.per_peer_window for pid in usable}

    @staticmethod
    def _only_slow(holders, limits):
        return all(limits.get(pid) == SLOW_PEER_WINDOW for pid in holders)

    def _my_share(self, cid, peers, limits):    #splitting chunks so that not all pull chunks through slow links
        owner = owner_of(cid)
        group = sorted({self.my_id, *(pid for pid in peers
                                      if limits.get(pid) == self.per_peer_window)} - {owner})
        return not group or group[cid % len(group)] == self.my_id

    def _pick_peer(self, cid, in_flight, limits):   
        unusable = {pid for pid in self.table.alive_peers() if pid not in limits}
        unusable.add(p.SERVER_ID)
        tried = self.tried.get(cid, set())
        best = self.table.get_best_peer(cid, exclude=unusable | tried)
        if best is None:                  # every usable holder already failed: start over
            best = self.table.get_best_peer(cid, exclude=unusable)
        if best is None or in_flight.get(best, 0) < limits[best]:
            return best
        # the best peer is full: take the next best one that has room
        full = {pid for pid in limits if in_flight.get(pid, 0) >= limits[pid]}
        return self.table.get_best_peer(cid, exclude=unusable | tried | full)

    def _server_allowed(self, cid, t):      #when no alive peer has the chunck, ask for other client's chunks
        owner = owner_of(cid)
        if owner == self.my_id:
            return True
        if t - self.last_progress >= STALL_AFTER:
            return True
        if self.table.is_alive(owner):
            return False                  # the owner will get it and advertise it
        if not self.table.knows(owner):
            return t - self.start_time >= FALLBACK_AFTER      # it may still join
        # the owner died: the survivors split its chunks, so the server sends each once
        survivors = sorted({self.my_id, *(i for i in self.table.alive_peers()
                                          if i != p.SERVER_ID)})
        if cid % len(survivors) == survivors.index(self.my_id):
            return True
        return t - self.last_progress >= FALLBACK_AFTER

     # timeouts and dead peers

    def _expire(self, t):
        slow_peers = set()
        for cid, pend in list(self.pending.items()):
            if t < pend.expires:
                continue
            del self.pending[cid]
            self.stats["timeouts"] += 1
            if pend.peer_id != p.SERVER_ID:
                self.tried.setdefault(cid, set()).add(pend.peer_id)
                slow_peers.add(pend.peer_id)
        for pid in slow_peers:            # count once per round, not once per chunk
            n = self.timeouts_in_row.get(pid, 0) + 1
            if n >= CHOKE_AFTER:
                self.choked_until[pid] = t + CHOKE_TIME
                n = 0
            self.timeouts_in_row[pid] = n

    def on_peers_dead(self, peer_ids):  #returns the chunk ids of dead peers
        dead = set(peer_ids)
        freed = [cid for cid, x in self.pending.items() if x.peer_id in dead]
        for cid in freed:
            del self.pending[cid]
        for pid in dead:
            self.timeouts_in_row.pop(pid, None)
            self.choked_until.pop(pid, None)
            for tried in self.tried.values():
                tried.discard(pid)        # it may come back with a clean record
        return freed

     # receiving 

    def on_chunk(self, sender_id, payload):     # advertising the chunk either delta or full bitmap
        if len(payload) != 2 + p.CHUNK_SIZE:
            return INVALID
        cid = p.parse_chunk_id(payload)
        if cid >= p.NUM_CHUNKS:
            return INVALID
        if sender_id != p.SERVER_ID and not self.table.knows(sender_id):
            return INVALID
        if self._source(sender_id) not in self.requested.get(cid, ()):
            return INVALID
        data = payload[2:]
        pend = self.pending.get(cid)

        if data != p.make_chunk(cid):     # content check: the chunk id fixes the content
            self.stats["corrupt_chunks"] += 1
            if pend is not None and pend.peer_id == sender_id:
                del self.pending[cid]
                if sender_id != p.SERVER_ID:
                    self.tried.setdefault(cid, set()).add(sender_id)
            return CORRUPT

        if sender_id != p.SERVER_ID:
            self.table.add_chunk(sender_id, cid)
            self.timeouts_in_row.pop(sender_id, None)
            self.choked_until.pop(sender_id, None)

        if cid in self.have:
            self.stats["duplicate_chunk_count"] += 1
            return DUPLICATE

        # a late answer (after the timeout) is still good data, so we keep it
        self.have[cid] = data
        self.pending.pop(cid, None)
        self.tried.pop(cid, None)
        if sender_id == p.SERVER_ID:
            self.stats["chunks_from_server"] += 1
        else:
            self.stats["chunks_from_peers"] += 1
        self.served_by[sender_id] = self.served_by.get(sender_id, 0) + 1
        self.last_progress = self.now()
        if self.done():
            self.completed_at = self.last_progress
            self.pending.clear()
        return NEW

    #  metrics 
    def metrics(self):
        s = self.stats
        useful = s["chunks_from_peers"] + s["chunks_from_server"]
        received = useful + s["duplicate_chunk_count"]
        return dict(
            completion_time_ms=None if self.completed_at is None
            else round((self.completed_at - self.start_time) * 1000.0, 3),
            p2p_transfer_ratio=s["chunks_from_peers"] / useful if useful else 0.0,
            duplicate_ratio=s["duplicate_chunk_count"] / received if received else 0.0,
            chunks_by_source=dict(sorted(self.served_by.items())),
            **s)
