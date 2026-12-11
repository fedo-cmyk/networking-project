
"""CartoSwap UDP client for seed-only and full-map runs."""

import argparse
from collections import defaultdict
from dataclasses import dataclass, field
import hashlib
import json
import select
import socket
import sys
import time
from pathlib import Path

import protocol as p
from metrics import RunMetrics



# Phase1Client beyeHfaz kol 7aga el client yehtagha: el socket, el peers, el chunks elly wasalet,
# el requests el mestanniya (pending), w el statistics.
class ClientConnection:
    def __init__(self, args):
        self.args = args
        self.server = (socket.gethostbyname(args.server_host), args.server_port)
        self.listen_port = args.listen_port or 5000 + args.number
        self.peer_id = 0
        self.peers = []
        self.seq = 0
        self.have = {}
        self.pending = {}
        self.targets = []
        self.started = None
        self.deadline = None
        self.stats = dict(sent_packets=0, received_packets=0, invalid_packets=0,
                          duplicate_chunk_count=0, retransmissions=0)
        args.log_dir.mkdir(parents=True, exist_ok=True)
        args.output_dir.mkdir(parents=True, exist_ok=True)
        self.log = p.PacketLog(str(args.log_dir / f'client{args.number}_packets.csv'))
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self.sock.bind((args.bind_host, self.listen_port))
            self.sock.setblocking(False)
        except Exception:
            self.sock.close()
            self.log.close()
            raise

    def close(self):
        self.sock.close()
        self.log.close()

    # ===== el ersal w el esteqbal =====
    # send: beyb3at packet lel server. receive_until: beyestanna resala sa7eeha le7ad deadline,
    # w beyetgahel ay packet mesh men el server aw mesh sa7ee7 men gher ma yeb3d el wa2t.
    def send(self, kind, payload, retransmission=False, *, address=None, flags=0, note=''):
        self.seq = (self.seq + 1) & 0xFFFFFFFF
        if retransmission:
            flags |= p.FLAG_RETX
        packet = p.pack(kind, self.seq, self.peer_id, payload, flags)
        address = self.server if address is None else address
        self.sock.sendto(packet, address)
        self.log.log('send', packet, address, note)
        self.stats['sent_packets'] += 1
        if retransmission:
            self.stats['retransmissions'] += 1
        return len(packet)

    def reject(self, reason):
        self.stats['invalid_packets'] += 1
        print(f'client {self.args.number}: ignored {reason}', flush=True)


class Phase1Client(ClientConnection):

    def receive_until(self, deadline):
        while True:
            now = time.monotonic()
            if now >= self.deadline:
                raise TimeoutError('overall run deadline exceeded')
            remaining = min(deadline, self.deadline) - now
            if remaining <= 0:
                return None
            ready, _, _ = select.select([self.sock], [], [], remaining)
            if not ready:
                return None
            try:
                raw, address = self.sock.recvfrom(65535)
            except (BlockingIOError, ConnectionResetError):
                continue          # ConnectionResetError: Windows beyeb3atha lamma el server mesh sha8al
            msg = p.unpack(raw)
            valid = (address == self.server and len(raw) <= p.MAX_DATAGRAM and msg is not None
                     and msg.peer_id == p.SERVER_ID)
            self.log.log('recv', raw, address, '' if valid else 'rejected_envelope_or_source')
            self.stats['received_packets'] += 1
            if not valid:
                self.stats['invalid_packets'] += 1
                continue
            return msg

    # beyb3at INIT w beyestanna PEER_LIST. law mawsalsh fi 500 ms beyeb3at tani (le7ad --attempts).
    # el ID elly byegi men el server hwa elly beyeHdded el slice, mesh raqm el command line.
    def join(self):
        for attempt in range(self.args.attempts):
            self.send(p.INIT, p.init_payload(self.listen_port), attempt > 0)
            deadline = time.monotonic() + self.args.timeout
            while True:
                msg = self.receive_until(deadline)
                if msg is None:
                    break
                if msg.type != p.PEER_LIST:
                    self.reject('non-PEER_LIST while joining')
                    continue
                body = msg.payload
                if len(body) < 3 or len(body) != 3 + 8 * body[2]:
                    self.reject('malformed PEER_LIST')
                    continue
                peer_id, peers = p.parse_peer_list(body)
                ids = [item[0] for item in peers]
                if (not 1 <= peer_id <= p.NUM_CLIENTS or
                        len(peers) >= p.NUM_CLIENTS or len(set(ids)) != len(ids) or
                        any(pid == peer_id or not 1 <= pid <= p.NUM_CLIENTS or port == 0
                            for pid, _, port in peers)):
                    self.reject('invalid peer registry')
                    continue
                self.peer_id, self.peers = peer_id, peers
                self.targets = list(p.slice_of(peer_id))[:self.args.chunks]
                print(f'client {self.args.number}: joined as peer {peer_id}; '
                      f'port {self.listen_port}; {len(peers)} known peers; '
                      f'seed chunks {self.targets[0]}..{self.targets[-1]}', flush=True)
                return
        raise TimeoutError(f'no valid PEER_LIST after {self.args.attempts} INIT attempts')

    # ===== el download =====
    # request: beyb3at CHUNK_REQ w beyesagel el deadline bta3o. download: beyb3at le7ad --window
    # requests f nafs el wa2t, w ay request et2akhar aktar men 500 ms beyetb3at tani. el chunk el
    # mawgood aw el corrupt aw el mesh matlob beyetgahel, w el duplicate beyet7seb bas.
    def request(self, cid, attempts):
        self.send(p.CHUNK_REQ, p.chunk_req_payload(cid), attempts > 1)
        self.pending[cid] = (time.monotonic() + self.args.timeout, attempts)

    def download(self):
        next_target = 0
        while len(self.have) < len(self.targets):
            if time.monotonic() >= self.deadline:
                raise TimeoutError('overall run deadline exceeded')
            while next_target < len(self.targets) and len(self.pending) < self.args.window:
                self.request(self.targets[next_target], 1)
                next_target += 1
            now = time.monotonic()
            for cid, (expires, attempts) in list(self.pending.items()):
                if now >= expires:
                    if attempts >= self.args.attempts:
                        raise TimeoutError(f'chunk {cid} missing after {attempts} attempts')
                    self.request(cid, attempts + 1)
            msg = self.receive_until(min(item[0] for item in self.pending.values()))
            if msg is None:
                continue
            if msg.type != p.CHUNK_DATA:
                self.reject('non-CHUNK_DATA while downloading')
                continue
            if len(msg.payload) != 2 + p.CHUNK_SIZE:
                self.reject('CHUNK_DATA length')
                continue
            cid = p.parse_chunk_id(msg.payload)
            chunk = msg.payload[2:]
            if cid not in self.targets or (cid not in self.have and cid not in self.pending):
                self.reject(f'unrequested chunk {cid}')
                continue
            if chunk != p.make_chunk(cid):
                self.reject(f'corrupt chunk {cid}')
                continue
            if cid in self.have:
                self.stats['duplicate_chunk_count'] += 1
                continue
            self.have[cid] = chunk
            del self.pending[cid]

    # ===== el tashghil el kamel =====
    # run: join, download, ba3dein beyegma3 el chunks bel ID (mesh bel wa2t el wasalo feeh) w beyektob
    # el .bin w el summary JSON fel results/.
    def run(self):
        self.started = time.monotonic()
        self.deadline = self.started + self.args.max_seconds
        self.join()
        self.download()
        assembled = b''.join(self.have[cid] for cid in self.targets)
        if len(self.have) != len(self.targets) or len(assembled) != len(self.targets) * p.CHUNK_SIZE:
            raise RuntimeError('incomplete seed slice')
        completion_ms = (time.monotonic() - self.started) * 1000
        stem = f'client{self.args.number}'
        binary_path = self.args.output_dir / f'{stem}_seed.bin'
        binary_path.write_bytes(assembled)
        summary = dict(
            status='ok', scope='phase1_server_seed_slice', client_number=self.args.number,
            peer_id=self.peer_id, server=list(self.server), listen_port=self.listen_port,
            known_peers=self.peers, chunk_ids=self.targets, chunks_received=len(self.have),
            total_map_chunks=p.NUM_CHUNKS, full_map_complete=len(self.have) == p.NUM_CHUNKS,
            bytes_assembled=len(assembled), sha256=hashlib.sha256(assembled).hexdigest(),
            seed_download_time_ms=round(completion_ms, 3), **self.stats)
        summary_path = self.args.output_dir / f'{stem}_summary.json'
        summary_path.write_text(json.dumps(summary, indent=2) + '\n', encoding='utf-8')
        print(f'client {self.args.number}: {len(self.have)}/{len(self.targets)} seed chunks verified '
              f'in {completion_ms:.0f} ms; {self.stats["retransmissions"]} retransmissions; '
              f'{self.stats["duplicate_chunk_count"]} duplicates', flush=True)
        print(f'Saved {binary_path} and {summary_path}', flush=True)
        return summary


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


@dataclass
class ChunkRequest:
    sources: dict = field(default_factory=dict)
    expires: float = 0.0
    attempts: int = 0
    destination: tuple = None


class FullMapClient(ClientConnection):
    HEARTBEAT_INTERVAL = 1.0
    PEER_TIMEOUT = 3.0
    FULL_BITMAP_INTERVAL = 0.75
    DELTA_INTERVAL = 0.10
    FALLBACK_GRACE = 4.0
    RTT_WAIT = 1.5          # wait for a first RTT sample before using a peer
    SLOW_MARGIN_MS = 30.0   # a peer is slow if its RTT exceeds the best RTT by this much
    DEFER_SECONDS = 3.0     # how long to leave slow-only chunks to the fast peers

    def __init__(self, args):
        super().__init__(args)
        self.peers = {}
        self.metrics = RunMetrics()
        self.requests = defaultdict(ChunkRequest)
        self.seed = set()
        self.advertised = set()
        self.next_delta = self.next_full = self.next_probe = self.next_refresh = 0.0
        self.next_complete = 0.0
        self.join_attempts = 0
        self.registry_seq = None
        self.completed = None
        self.completion_announcements = 0
        self.wanted = {}

    def transmit(self, kind, payload, address=None, *, flags=0, retry=False, note=''):
        size = self.send(kind, payload, retry, address=address, flags=flags, note=note)
        self.metrics.packet(kind, size, sent=True)

    def update_registry(self, msg, now):
        your_id, entries = p.parse_peer_list(msg.payload)
        ids = {pid for pid, _, _ in entries}
        addresses = {(ip, port) for _, ip, port in entries}
        expected_id = self.peer_id or (self.args.number if self.args.request_peer_id else your_id)
        if (your_id != expected_id or not 1 <= your_id <= p.NUM_CLIENTS or
                len(ids) != len(entries) or len(addresses) != len(entries) or
                your_id in ids or self.server in addresses or
                any(not 1 <= pid <= p.NUM_CLIENTS or port == 0 for pid, _, port in entries)):
            return 'invalid_peer_registry'
        if self.registry_seq is not None:
            difference = (msg.seq - self.registry_seq) & 0xFFFFFFFF
            if not 0 < difference < 0x80000000:
                return ''
        self.registry_seq = msg.seq
        if not self.peer_id:
            self.peer_id = your_id
            self.seed = set(p.slice_of(your_id))
            self.next_refresh = now + 1.0
            print(f'client {self.args.number}: joined as peer {your_id}', flush=True)
        for pid, ip, port in entries:
            address = (ip, port)
            peer = self.peers.get(pid)
            if peer is None or peer.address != address:
                self.peers[pid] = Peer(address, now, pid=pid)
                self.transmit(p.CHUNK_BITMAP, p.bitmap_pack(self.have), address)
        return ''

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

    def request_chunk(self, cid, address, now):
        request = self.requests[cid]
        if request.attempts >= self.args.attempts:
            raise TimeoutError(f'chunk {cid} missing after {request.attempts} attempts')
        self.transmit(p.CHUNK_REQ, p.chunk_req_payload(cid), address,
                      retry=request.attempts > 0, note=f'chunk={cid}')
        request.sources[address] = request.sources.get(address, 0) + 1
        request.destination = address
        request.attempts += 1
        request.expires = now + self.args.timeout
        self.pending[cid] = request

    def schedule(self, now):
        for cid, request in self.pending.items():
            if request.expires <= now:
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
            return f'corrupt_chunk={cid}'
        if cid in self.have:
            self.stats['duplicate_chunk_count'] += 1
            return f'duplicate_chunk={cid}'
        self.have[cid] = chunk
        del self.pending[cid]
        self.metrics.chunk(msg.peer_id)
        if len(self.have) == p.NUM_CHUNKS:
            self.completed = now
        return f'accepted_chunk={cid}'

    def dispatch(self, msg, address, peer, now):
        if msg.type == p.PEER_LIST:
            return self.update_registry(msg, now)
        if msg.type == p.CHUNK_DATA:
            return self.receive_chunk(msg, address, now)
        if msg.type == p.PEER_HEARTBEAT:
            if not p.is_reply(msg):
                self.transmit(p.PEER_HEARTBEAT, msg.payload, address, flags=p.FLAG_REPLY)
            elif peer is not None and p.parse_heartbeat(msg.payload) == peer.probe:
                rtt = (p.now_us() - peer.probe) / 1000
                peer.rtt_ms = 0.8 * peer.rtt_ms + 0.2 * rtt if peer.rtt_ms else rtt
                peer.loss *= 0.8
                peer.rtt_samples += 1
                peer.probe = None
                self.metrics.heartbeat(msg.peer_id, (now - self.started) * 1000, rtt)
        elif msg.type == p.CHUNK_BITMAP:
            # Availability is monotonic for a registered endpoint, including reordered full maps.
            peer.chunks = p.bitmap_merge(peer.chunks, msg.payload)
        elif msg.type == p.CHUNK_REQ:
            cid = p.parse_chunk_id(msg.payload)
            if cid >= p.NUM_CHUNKS:
                return f'invalid_chunk={cid}'
            if cid in self.have:
                self.transmit(p.CHUNK_DATA, p.chunk_data_payload(cid, self.have[cid]), address,
                              note=f'chunk={cid}')
            return f'chunk={cid}'
        elif msg.type == p.MAP_COMPLETE:
            peer.complete = True
            peer.chunks.update(range(p.NUM_CHUNKS))
        return ''

    def receive(self):
        try:
            raw, address = self.sock.recvfrom(65535)
        except (BlockingIOError, ConnectionResetError):
            return
        now = p.now()
        self.stats['received_packets'] += 1
        msg = p.unpack(raw)
        peer = self.peers.get(msg.peer_id) if msg else None
        note = 'rejected_envelope_payload_or_source'
        server_types = (p.PEER_LIST, p.CHUNK_DATA, p.PEER_HEARTBEAT)
        peer_types = (p.CHUNK_DATA, p.CHUNK_REQ, p.CHUNK_BITMAP, p.PEER_HEARTBEAT, p.MAP_COMPLETE)
        if msg and p.payload_ok(msg) and (
                (address == self.server and msg.peer_id == p.SERVER_ID and msg.type in server_types)
                or (peer is not None and peer.address == address and msg.type in peer_types)):
            note = self.dispatch(msg, address, peer, now)
            if not self.invalid_note(note):
                self.metrics.packet(msg.type, len(raw), sent=False)
                if peer is not None:
                    peer.last_seen = now
        self.log.log('recv', raw, address, note)
        if self.invalid_note(note):
            self.stats['invalid_packets'] += 1

    @staticmethod
    def invalid_note(note):
        return note.startswith(('invalid_', 'rejected_', 'unrequested_', 'corrupt_'))

    def announce_completion(self, now):
        digest = p.map_digest(self.have[cid] for cid in range(p.NUM_CHUNKS))
        payload = p.map_complete_payload((self.completed - self.started) * 1000, digest)
        retry = self.completion_announcements > 0
        self.transmit(p.MAP_COMPLETE, payload, retry=retry)
        for peer in self.peers.values():
            self.transmit(p.MAP_COMPLETE, payload, peer.address, retry=retry)
        self.completion_announcements += 1
        self.next_complete = now + self.args.timeout

    def exchange(self):
        while True:
            now = p.now()
            if self.completed is None and now >= self.deadline:
                raise TimeoutError('overall run deadline exceeded')
            if now >= self.next_refresh:
                if not self.peer_id and self.join_attempts >= self.args.attempts:
                    raise TimeoutError(f'no valid PEER_LIST after {self.join_attempts} INIT attempts')
                want_id = self.args.number if self.args.request_peer_id else 0
                self.transmit(p.INIT, p.init_payload(self.listen_port, want_id),
                              retry=not self.peer_id and self.join_attempts > 0)
                self.join_attempts += 1
                self.next_refresh = now + (1.0 if self.peer_id else self.args.timeout)
            wake_at = now + 0.02
            if self.peer_id:
                if self.completed is None:
                    self.schedule(now)
                self.advertise_and_probe(now)
                if self.completed is not None:
                    if now >= self.next_complete:
                        self.announce_completion(now)
                    all_done = (len(self.peers) == p.NUM_CLIENTS - 1 and
                                all(peer.complete for peer in self.peers.values()))
                    if (now >= self.completed + self.args.linger or
                            (all_done and self.completion_announcements >= 3)):
                        return
                    wake_at = min(wake_at, self.completed + self.args.linger)
            if select.select([self.sock], [], [], max(0, wake_at - p.now()))[0]:
                self.receive()

    def run(self):
        self.started = p.now()
        self.deadline = self.started + self.args.max_seconds
        error = None
        try:
            self.exchange()
        except (OSError, ValueError, RuntimeError, KeyboardInterrupt) as exc:
            error = exc
            raise
        finally:
            self.save_result(error)

    def save_result(self, error):
        stem = f'client{self.args.number}'
        binary_path = self.args.output_dir / f'{stem}_map.bin'
        completed = self.completed is not None
        digest = None
        completion_ms = None
        if completed:
            assembled = b''.join(self.have[cid] for cid in range(p.NUM_CHUNKS))
            binary_path.write_bytes(assembled)
            digest = hashlib.sha256(assembled).hexdigest()
            completion_ms = round((self.completed - self.started) * 1000, 3)
        else:
            binary_path.unlink(missing_ok=True)
        result = dict(
            status='ok' if error is None else 'failed',
            error=(str(error) or type(error).__name__) if error is not None else None,
            scope='phase2_full_map', client_number=self.args.number, peer_id=self.peer_id,
            server=list(self.server), listen_port=self.listen_port,
            chunks_received=len(self.have), total_map_chunks=p.NUM_CHUNKS,
            full_map_complete=completed, bytes_assembled=len(self.have) * p.CHUNK_SIZE if completed else 0,
            sha256=digest, completion_time_ms=completion_ms, **self.stats)
        self.metrics.write(self.args.output_dir, stem, result)
        if completed:
            print(f'client {self.args.number}: {len(self.have)}/{p.NUM_CHUNKS} chunks verified '
                  f'in {completion_ms:.0f} ms; {self.metrics.peer_chunks} via peers', flush=True)


# ===== el arguments =====
# el options bta3et el command line (kolohom leha default, bas el raqm el awel matloob).
def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('number', type=int, choices=range(1, p.NUM_CLIENTS + 1),
                        help='local instance number; default port is 5000 + number')
    parser.add_argument('--server-host', default='127.0.0.1')
    parser.add_argument('--server-port', type=int, default=p.SERVER_PORT)
    parser.add_argument('--bind-host', default='0.0.0.0')
    parser.add_argument('--listen-port', type=int)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--chunks', type=int, default=p.SLICE_SIZE,
                        help='number of chunks from assigned seed slice (default: all 64)')
    modes.add_argument('--full-map', action='store_true', help='seed and exchange all map chunks')
    parser.add_argument('--request-peer-id', action='store_true',
                        help='request the CLI instance number as the peer ID from a Phase 2 tracker')
    parser.add_argument('--linger', type=float, default=5.0,
                        help='seconds to keep serving peers after completing the map')
    parser.add_argument('--window', type=int, default=4, help='concurrent chunk requests (1..8)')
    parser.add_argument('--timeout', type=float, default=p.CHUNK_TTL, help='retry timeout, at most 0.5 s')
    parser.add_argument('--attempts', type=int, default=10, help='maximum sends per request, including first')
    parser.add_argument('--max-seconds', type=float, default=30.0, help='overall network deadline')
    parser.add_argument('--log-dir', type=Path, default=Path('logs'))
    parser.add_argument('--output-dir', type=Path, default=Path('results'))
    args = parser.parse_args(argv)
    if not 1 <= args.server_port <= 65535 or (args.listen_port is not None and not 1 <= args.listen_port <= 65535):
        parser.error('ports must be between 1 and 65535')
    if not 1 <= args.chunks <= p.SLICE_SIZE:
        parser.error(f'--chunks must be between 1 and {p.SLICE_SIZE}; server only seeds your slice')
    if not 1 <= args.window <= 8:
        parser.error('--window must be between 1 and 8')
    if not 0 < args.timeout <= p.CHUNK_TTL:
        parser.error('--timeout must be positive and at most 0.5 seconds')
    if args.attempts < 1 or not 0 < args.max_seconds < float('inf'):
        parser.error('--attempts and --max-seconds must be positive and finite')
    if not 0 <= args.linger < float('inf'):
        parser.error('--linger must be nonnegative and finite')
    if args.request_peer_id and not args.full_map:
        parser.error('--request-peer-id requires --full-map')
    return args


# ===== main =====
# beyeshaghal el client w beyrag3 exit code: 0 = nagah, 1 = fashal, 130 = etwa2af b Ctrl+C.
def main(argv=None):
    args = arguments(argv)
    client = None
    try:
        client = FullMapClient(args) if args.full_map else Phase1Client(args)
        client.run()
        return 0
    except (OSError, ValueError, RuntimeError) as exc:
        print(f'client {args.number}: FAILED: {exc}', file=sys.stderr, flush=True)
        return 1
    except KeyboardInterrupt:
        print(f'client {args.number}: interrupted', file=sys.stderr)
        return 130
    finally:
        if client is not None:
            client.close()


if __name__ == '__main__':
    sys.exit(main())
