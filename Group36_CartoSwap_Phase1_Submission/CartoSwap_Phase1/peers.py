import protocol as p 

# ---- settings (to be tuned after the netem tests) ----------------------------
PING_INTERVAL = 0.5      # heartbeat to each peer every 0.5 s
PING_TIMEOUT = 0.5       # an unanswered heartbeat counts as lost after 0.5 s
DEAD_AFTER = 3           # 3 lost heartbeats in a row (and nothing else heard) -> dead peer
RTT_ALPHA = 0.125        # smoothing: new = 0.875 * old + 0.125 * sample    (RTT new)
LOSS_WINDOW = 20         # loss is measured over the last 20 heartbeats
LOSS_WEIGHT = 10         # score = rtt_ms * (1 + loss * LOSS_WEIGHT)   (lower = better)
DEFAULT_RTT_MS = 50.0    # RTT assumed for a peer not measured yet, so it gets tried

class PeerInfo :
    def __init__(self,peer_id, addr , t):
        self.peer_id=peer_id
        self.addr=addr   # ip , port 
        self.alive=True
        self.last_seen = t  #last time any packet came from it
        #RTT
        self.srtt = None                 # smoothed RTT in seconds (None = no sample yet)
        self.rtt_sum = 0.0               # for the plain average (metric)
        self.rtt_count = 0
        # loss / liveness
        self.pending = {}                # ping timestamp (us) -> time sent
        self.outcomes = []               # last results: True = answered, False = lost
        self.missed = 0                  # lost heartbeats in a row
        self.last_ping_sent = None
        self.pings_sent = 0
        self.replies = 0
        # what it has
        self.bitmap = set()
        self.bitmap_seq = None
         

class PeerTable:
    def __init__(self, clock=None, ping_interval=PING_INTERVAL,
                 ping_timeout=PING_TIMEOUT, dead_after=DEAD_AFTER):
        self.now = clock or p.now
        self.ping_interval = ping_interval
        self.ping_timeout = ping_timeout
        self.dead_after = dead_after
        self.peers = {}                  # peer_id -> PeerInfo
        
    def add_peer(self, peer_id, addr):
        """From a PEER_LIST, or from a packet sent by an unknown peer."""
        previous = self.peers.get(peer_id)
        if previous is None or previous.addr != addr:
            info = PeerInfo(peer_id, addr, self.now())
            if previous is not None:
                info.rtt_sum = previous.rtt_sum
                info.rtt_count = previous.rtt_count
            self.peers[peer_id] = info
        return self.peers[peer_id]

    def knows(self, peer_id):
        return peer_id in self.peers

    def is_alive(self, peer_id):
        info = self.peers.get(peer_id)
        return info is not None and info.alive

    def alive_peers(self):
        return [pid for pid, info in self.peers.items() if info.alive]

    def addr_of(self, peer_id):
        return self.peers[peer_id].addr
    
    
    
    def due_for_ping(self): 
#Alive peers that should get a heartbeat now.
#meaning they were never pinged,or the last ping was at least 0.5s ago.
        t = self.now()
        return [pid for pid, info in self.peers.items()
                if info.alive and (info.last_ping_sent is None
                                   or t - info.last_ping_sent >= self.ping_interval)]

    def new_ping(self, peer_id):
        """Call when you are about to send a heartbeat. Returns the timestamp (us) to
        put in the payload: p.heartbeat_payload(ts). The peer echoes it back."""
        info = self.peers[peer_id]
        t = self.now()
        ts = int(t * 1_000_000)
        while ts in info.pending:        # keep every ping id unique
            ts += 1
        info.pending[ts] = t
        info.last_ping_sent = t
        info.pings_sent += 1
        return ts

    def on_ping_reply(self, peer_id, ts):
        """Call when a heartbeat REPLY arrives (ts = the echoed timestamp).
        Returns the RTT in seconds, or None if this ping is unknown or already expired."""
        info = self.peers.get(peer_id)
        if info is None:
            return None
        self.on_any_packet(peer_id)
        sent = info.pending.pop(ts, None)
        if sent is None:                 # a late reply: do not count it twice
            return None
        rtt = self.now() - sent
        info.srtt = rtt if info.srtt is None else (1 - RTT_ALPHA) * info.srtt + RTT_ALPHA * rtt
        info.rtt_sum += rtt
        info.rtt_count += 1
        info.replies += 1
        self._record(info, True)
        return rtt

    @staticmethod
    def _record(info, ok):
        info.outcomes.append(ok)
        if len(info.outcomes) > LOSS_WINDOW:
            info.outcomes.pop(0)
            
            
    def on_any_packet(self, peer_id):
        """Call for EVERY valid packet from a peer. A peer that sends us data is alive,
        even if it ignores our pings."""
        info = self.peers.get(peer_id)
        if info is not None:
            info.last_seen = self.now()
            info.missed = 0
            info.alive = True

    def tick(self):
        """Call in every loop. Expires old pings and finds dead peers.
        Returns the peers that JUST died, so the scheduler can re-route their requests."""
        t = self.now()
        newly_dead = []
        for pid, info in self.peers.items():
            for ts, sent in list(info.pending.items()):
                if t - sent >= self.ping_timeout:
                    del info.pending[ts]
                    self._record(info, False)
                    info.missed += 1
            if info.alive and info.missed >= self.dead_after:
                info.alive = False
                info.pending.clear()
                info.bitmap = set()      # a dead peer's chunks are not available
                info.bitmap_seq = None
                newly_dead.append(pid)
        return newly_dead

    def on_bitmap(self, peer_id, payload, delta=False, *, seq=None):
        """Call for a CHUNK_BITMAP. payload = the 32 bytes. delta = p.is_delta(msg).
        A current full bitmap replaces our view. Deltas and older snapshots
        merge their bits into it."""
        info = self.peers.get(peer_id)
        if info is None:
            return
        reordered = (seq is not None and info.bitmap_seq is not None and
                     not 0 < ((seq - info.bitmap_seq) & 0xFFFFFFFF) < 0x80000000)
        have = p.bitmap_unpack(payload)
        info.bitmap = (info.bitmap | have) if delta or reordered else have
        if seq is not None and not reordered:
            info.bitmap_seq = seq

    def add_chunk(self, peer_id, chunk_id):
        """We learned one more chunk of this peer (e.g. it just sent us that chunk)."""
        info = self.peers.get(peer_id)
        if info is not None:
            info.bitmap.add(chunk_id)

    def has_chunk(self, peer_id, chunk_id):
        info = self.peers.get(peer_id)
        return info is not None and chunk_id in info.bitmap
    
    
    
    def loss_rate(self, peer_id):
        o = self.peers[peer_id].outcomes
        return o.count(False) / len(o) if o else 0.0

    def rtt_ms(self, peer_id): #smoothed rtt 
        s = self.peers[peer_id].srtt
        return DEFAULT_RTT_MS if s is None else s * 1000.0

    def score(self, peer_id):#score = rtt_ms × (1 + loss × 10)
        """Lower is better. A slow or lossy peer gets a bigger number."""
        return self.rtt_ms(peer_id) * (1 + self.loss_rate(peer_id) * LOSS_WEIGHT)

    def get_best_peer(self, chunk_id, exclude=()):
        """Best ALIVE peer that HAS this chunk, skipping `exclude`. None if nobody."""
        best, best_score = None, None
        for pid, info in self.peers.items():
            if not info.alive or pid in exclude or chunk_id not in info.bitmap:
                continue
            s = self.score(pid)
            if best_score is None or s < best_score:
                best, best_score = pid, s
        return best
    
    def get_mean_rtts(self):
        """{peer_id: average RTT in ms over all samples, or None} -> mean_rtt_per_peer."""
        return {pid: (info.rtt_sum / info.rtt_count) * 1000.0 if info.rtt_count else None
                for pid, info in self.peers.items()}

    def snapshot(self):
        return {pid: dict(addr=info.addr, alive=info.alive,
                          rtt_ms=None if info.srtt is None else round(info.srtt * 1000, 3),
                          loss=round(self.loss_rate(pid), 3), score=round(self.score(pid), 3),
                          chunks=len(info.bitmap), pings=info.pings_sent, replies=info.replies)
                for pid, info in self.peers.items()}



