"""Per-client results and raw heartbeat samples for full-map runs."""

import csv
import json
from collections import defaultdict
from statistics import mean

import protocol as p


class RunMetrics:
    def __init__(self):
        self.server_chunks = 0
        self.peer_chunks = 0
        self.signaling_sent_bytes = 0
        self.signaling_received_bytes = 0
        self.bitmap_heartbeat_sent = 0
        self.samples = defaultdict(list)
        self.rtt_rows = []

    def packet(self, kind, size, *, sent):
        if kind == p.CHUNK_DATA:
            return
        if sent and kind in (p.CHUNK_BITMAP, p.PEER_HEARTBEAT):
            self.bitmap_heartbeat_sent += size + 28
        if sent:
            self.signaling_sent_bytes += size + 28
        else:
            self.signaling_received_bytes += size + 28

    def chunk(self, source_id):
        if source_id == p.SERVER_ID:
            self.server_chunks += 1
        else:
            self.peer_chunks += 1

    def heartbeat(self, peer_id, elapsed_ms, rtt_ms):
        self.samples[peer_id].append(rtt_ms)
        self.rtt_rows.append(dict(peer_id=peer_id, elapsed_ms=round(elapsed_ms, 3),
                                  rtt_ms=round(rtt_ms, 3)))

    def write(self, folder, stem, result):
        total = self.server_chunks + self.peer_chunks
        own_id = result['peer_id']
        peers = [pid for pid in range(1, p.NUM_CLIENTS + 1) if pid != own_id]
        rtt = {pid: round(mean(self.samples[pid]), 3) if self.samples[pid] else None
               for pid in peers}
        summary = dict(
            result, server_chunks=self.server_chunks, peer_chunks=self.peer_chunks,
            p2p_ratio=round(self.peer_chunks / total, 6) if total else None,
            signaling_sent_bytes=self.signaling_sent_bytes,
            signaling_received_bytes=self.signaling_received_bytes,
            signaling_overhead_bytes=self.signaling_sent_bytes + self.signaling_received_bytes,
            bitmap_heartbeat_bytes_sent=self.bitmap_heartbeat_sent,
            chunk_payload_bytes=total * p.CHUNK_SIZE,
            signaling_overhead_ratio=(round(self.bitmap_heartbeat_sent / (total * p.CHUNK_SIZE), 4)
                                      if total else None),
            mean_rtt_ms_per_peer=rtt,
            rtt_samples_per_peer={pid: len(self.samples[pid]) for pid in peers},
        )
        (folder / f'{stem}_summary.json').write_text(
            json.dumps(summary, indent=2) + '\n', encoding='utf-8')

        columns = ('client_number', 'peer_id', 'status', 'error', 'completion_time_ms',
                   'chunks_received', 'server_chunks', 'peer_chunks', 'p2p_ratio',
                   'duplicate_chunk_count', 'signaling_overhead_bytes',
                   'signaling_sent_bytes', 'signaling_received_bytes',
                   'bitmap_heartbeat_bytes_sent', 'chunk_payload_bytes', 'signaling_overhead_ratio',
                   'retransmissions', 'invalid_packets')
        row = {name: summary[name] for name in columns}
        for pid in range(1, p.NUM_CLIENTS + 1):
            row[f'peer{pid}_mean_rtt_ms'] = rtt.get(pid)
            row[f'peer{pid}_rtt_samples'] = len(self.samples[pid]) if pid in rtt else None
        self.write_csv(folder / f'{stem}_metrics.csv', list(row), [row])
        self.write_csv(folder / f'{stem}_rtt.csv', ['peer_id', 'elapsed_ms', 'rtt_ms'],
                       self.rtt_rows)
        return summary

    @staticmethod
    def write_csv(path, fields, rows):
        with path.open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
