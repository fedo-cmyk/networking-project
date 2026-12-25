"""Peer side of the full-map client: peer state, bitmaps, heartbeats and uploads."""

from dataclasses import dataclass, field

import protocol as p


@dataclass
class Peer:
    address: tuple
    last_seen: float
    chunks: set = field(default_factory=set)
    probe: int = None
    rtt_ms: float = 0.0
    loss: float = 0.0
    complete: bool = False
    pid: int = 0
    rtt_samples: int = 0

    def score(self):
        return self.rtt_ms + 500 * self.loss


class PeerMixin:
    """Everything the client does with other peers. Mixed into FullMapClient."""

    HEARTBEAT_INTERVAL = 1.0
    PEER_TIMEOUT = 3.0
    FULL_BITMAP_INTERVAL = 0.75
    DELTA_INTERVAL = 0.10

    def init_peers(self):
        self.peers = {}
        self.advertised = set()
        self.next_delta = self.next_full = self.next_probe = 0.0

    def add_peers(self, entries, now):
        for pid, ip, port in entries:
            address = (ip, port)
            peer = self.peers.get(pid)
            if peer is None or peer.address != address:
                self.peers[pid] = Peer(address, now, pid=pid)
                self.transmit(p.CHUNK_BITMAP, p.bitmap_pack(self.have), address)

    def advertise_and_probe(self, now):
        if now >= self.next_full:
            for peer in self.peers.values():
                self.transmit(p.CHUNK_BITMAP, p.bitmap_pack(self.have), peer.address)
            self.advertised = set(self.have)
            self.next_full = now + self.FULL_BITMAP_INTERVAL
            self.next_delta = now + self.DELTA_INTERVAL
        elif now >= self.next_delta:
            if self.have.keys() != self.advertised:
                delta = p.bitmap_delta(self.advertised, self.have)
                for peer in self.peers.values():
                    self.transmit(p.CHUNK_BITMAP, delta, peer.address, flags=p.FLAG_DELTA)
                self.advertised = set(self.have)
            self.next_delta = now + self.DELTA_INTERVAL
        if now >= self.next_probe:
            stamp = p.now_us()
            payload = p.heartbeat_payload(stamp)
            self.transmit(p.PEER_HEARTBEAT, payload)
            for peer in self.peers.values():
                if peer.probe is not None:
                    peer.loss = 0.8 * peer.loss + 0.2
                peer.probe = stamp
                self.transmit(p.PEER_HEARTBEAT, payload, peer.address)
            self.next_probe = now + self.HEARTBEAT_INTERVAL

    def on_heartbeat(self, msg, address, peer, now):
        if not p.is_reply(msg):
            self.transmit(p.PEER_HEARTBEAT, msg.payload, address, flags=p.FLAG_REPLY)
        elif peer is not None and p.parse_heartbeat(msg.payload) == peer.probe:
            rtt = (p.now_us() - peer.probe) / 1000
            peer.rtt_ms = 0.8 * peer.rtt_ms + 0.2 * rtt if peer.rtt_ms else rtt
            peer.loss *= 0.8
            peer.rtt_samples += 1
            peer.probe = None
            self.metrics.heartbeat(msg.peer_id, (now - self.started) * 1000, rtt)
        return ''

    def on_bitmap(self, msg, peer):
        # Availability is monotonic for a registered endpoint, including reordered full maps.
        peer.chunks = p.bitmap_merge(peer.chunks, msg.payload)
        return ''

    def on_chunk_request(self, msg, address):
        cid = p.parse_chunk_id(msg.payload)
        if cid >= p.NUM_CHUNKS:
            return f'invalid_chunk={cid}'
        if cid in self.have:
            self.transmit(p.CHUNK_DATA, p.chunk_data_payload(cid, self.have[cid]), address,
                          note=f'chunk={cid}')
        return f'chunk={cid}'

    def on_map_complete(self, peer):
        peer.complete = True
        peer.chunks.update(range(p.NUM_CHUNKS))
        return ''
