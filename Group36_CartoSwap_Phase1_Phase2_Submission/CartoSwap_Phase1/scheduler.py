"""Chunk scheduler: picks a source for each chunk, handles timeouts and replies."""

from collections import defaultdict
from dataclasses import dataclass, field

import protocol as p


@dataclass
class ChunkRequest:
    sources: dict = field(default_factory=dict)
    expires: float = 0.0
    attempts: int = 0
    destination: tuple = None


class SchedulerMixin:
    """Download scheduling. Mixed into FullMapClient, next to PeerMixin."""

    FALLBACK_GRACE = 4.0
    RTT_WAIT = 1.5          # wait for a first RTT sample before using a peer
    SLOW_MARGIN_MS = 30.0   # a peer is slow if its RTT exceeds the best RTT by this much
    DEFER_SECONDS = 3.0     # how long to leave slow-only chunks to the fast peers

    def init_scheduler(self):
        self.requests = defaultdict(ChunkRequest)
        self.seed = set()
        self.wanted = {}

    def choose_source(self, cid, now):
        if cid in self.seed:
            return self.server
        request = self.requests.get(cid)
        counts = request.sources if request else {}
        candidates = [peer for peer in self.peers.values()
                      if cid in peer.chunks and now - peer.last_seen < self.PEER_TIMEOUT
                      and (peer.rtt_samples or now - self.started >= self.RTT_WAIT)]
        if candidates:
            fast_ids, slow_ids, me_fast = self.classify(now)
            quick = [peer for peer in candidates if peer.pid not in slow_ids]
            if quick:
                candidates = quick
            elif request is None and not self.take_slow(cid, now, fast_ids, me_fast):
                return None
            best = min(candidates, key=lambda peer: (counts.get(peer.address, 0), peer.score()))
            # Retry a live peer once before spending the seeder's bandwidth on a fallback.
            if counts.get(best.address, 0) <= counts.get(self.server, 0) + 1:
                return best.address
        if request is not None or now - self.started >= self.FALLBACK_GRACE:
            return self.server
        return None

    def classify(self, now):
        live = {pid: peer for pid, peer in self.peers.items()
                if peer.rtt_samples and now - peer.last_seen < self.PEER_TIMEOUT}
        if not live:
            return set(), set(), False
        best = min(peer.rtt_ms for peer in live.values())
        slow = {pid for pid, peer in live.items() if peer.rtt_ms > best + self.SLOW_MARGIN_MS}
        return set(live) - slow, slow, best < self.SLOW_MARGIN_MS

    def take_slow(self, cid, now, fast_ids, me_fast):
        # A chunk held only by slow peers: fast clients split the work (cid modulo group size),
        # everyone else waits for a fast peer to hold it, up to DEFER_SECONDS.
        if now - self.wanted.setdefault(cid, now) >= self.DEFER_SECONDS:
            return True
        if not me_fast:
            return False
        group = sorted(fast_ids | {self.peer_id})
        return cid % len(group) == group.index(self.peer_id)

    def _source_id(self, address):
        if address == self.server:
            return p.SERVER_ID
        for peer in self.peers.values():
            if peer.address == address:
                return peer.pid
        return -1

    def _elapsed_ms(self, now):
        return (now - self.started) * 1000 if self.started is not None else 0.0

    def request_chunk(self, cid, address, now):
        request = self.requests[cid]
        if request.attempts >= self.args.attempts:
            raise TimeoutError(f'chunk {cid} missing after {request.attempts} attempts')
        self.transmit(p.CHUNK_REQ, p.chunk_req_payload(cid), address,
                      retry=request.attempts > 0, note=f'chunk={cid}')
        request.sources[address] = request.sources.get(address, 0) + 1
        request.destination = address
        request.attempts += 1
        if getattr(self, 'metrics', None) is not None:
            self.metrics.max_attempts = self.args.attempts
            self.metrics.record_attempt(cid, self._source_id(address),
                                        self._elapsed_ms(now), cid in self.seed)
        request.expires = now + self.args.timeout
        self.pending[cid] = request

    def schedule(self, now):
        for cid, request in self.pending.items():
            if request.expires <= now:
                if getattr(self, 'metrics', None) is not None and request.destination:
                    self.metrics.record_timeout(cid, self._source_id(request.destination))
                address = self.choose_source(cid, now)
                print(f'client {self.args.number}: timeout chunk {cid} from '
                      f'{request.destination}; retry to {address}', flush=True)
                self.request_chunk(cid, address, now)
        slots = self.args.window - len(self.pending)
        if not slots:
            return
        remaining_seed = sorted(self.seed - self.have.keys() - self.pending.keys())
        active_seed = len(self.seed & self.pending.keys())
        preferred = remaining_seed[:max(0, min(2, self.args.window) - active_seed)]
        for cid in preferred[:slots]:
            self.request_chunk(cid, self.server, now)
        for cid in range(p.NUM_CHUNKS):
            if len(self.pending) == self.args.window:
                break
            if cid in self.seed or cid in self.have or cid in self.pending:
                continue
            address = self.choose_source(cid, now)
            if address is not None:
                self.request_chunk(cid, address, now)
        for cid in remaining_seed[len(preferred):]:
            if len(self.pending) == self.args.window:
                break
            self.request_chunk(cid, self.server, now)

    def receive_chunk(self, msg, address, now):
        cid = p.parse_chunk_id(msg.payload)
        request = self.requests.get(cid)
        if request is None or address not in request.sources:
            return f'unrequested_chunk={cid}'
        chunk = msg.payload[2:]
        if chunk != p.make_chunk(cid):
            if getattr(self, 'metrics', None) is not None:
                self.metrics.record_bad(cid, 'corrupt')
            return f'corrupt_chunk={cid}'
        if cid in self.have:
            self.stats['duplicate_chunk_count'] += 1
            if getattr(self, 'metrics', None) is not None:
                self.metrics.record_bad(cid, 'duplicate')
            return f'duplicate_chunk={cid}'
        self.have[cid] = chunk
        del self.pending[cid]
        self.metrics.chunk(msg.peer_id)
        self.metrics.record_accepted(cid, msg.peer_id, self._elapsed_ms(now),
                                     request.attempts)
        if len(self.have) == p.NUM_CHUNKS:
            self.completed = now
        return f'accepted_chunk={cid}'
