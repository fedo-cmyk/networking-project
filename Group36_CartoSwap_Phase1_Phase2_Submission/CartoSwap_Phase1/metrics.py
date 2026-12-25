"""Per-client results and raw heartbeat samples for full-map runs."""

import csv
import json
from collections import defaultdict
from statistics import mean

import protocol as p


RETRY_FIELDS = ('client_number', 'peer_id', 'chunk_id', 'is_seed_chunk',
                'total_attempts', 'retry_count', 'attempts_by_source',
                'attempt_history', 'timeouts_by_source',
                'accepted_source_id', 'accepted_source_type', 'accepted_on_attempt',
                'first_attempt_ms', 'accepted_ms', 'time_to_accept_ms',
                'duplicate_copies', 'corrupt_copies', 'status')


def source_label(source_id):
    if source_id == p.SERVER_ID:
        return 'server'
    if source_id and source_id > 0:
        return f'peer{source_id}'
    return f'unknown{source_id}'


def format_counts(counts):
    """counts: {source_id: n} in insertion order -> 'peer2=2;server=1'."""
    return ';'.join(f'{source_label(sid)}={n}' for sid, n in counts.items() if n)


class RunMetrics:
    def __init__(self):
        self.server_chunks = 0
        self.peer_chunks = 0
        self.signaling_sent_bytes = 0
        self.signaling_received_bytes = 0
        self.bitmap_heartbeat_sent = 0
        self.samples = defaultdict(list)
        self.rtt_rows = []
        self.chunk_records = {}
        self.max_attempts = None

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

    # ----- per-chunk retry tracking (recorded by the scheduler) -----
    def _record(self, cid):
        return self.chunk_records.setdefault(cid, dict(
            is_seed_chunk=False, attempts=[], timeouts={},
            accepted_source_id=None, accepted_ms=None, accepted_on_attempt=None,
            duplicate_copies=0, corrupt_copies=0))

    def record_attempt(self, cid, source_id, elapsed_ms, is_seed=False):
        rec = self._record(cid)
        rec['attempts'].append((source_id, round(elapsed_ms, 3)))
        rec['is_seed_chunk'] = rec['is_seed_chunk'] or bool(is_seed)

    def record_timeout(self, cid, source_id):
        rec = self._record(cid)
        rec['timeouts'][source_id] = rec['timeouts'].get(source_id, 0) + 1

    def record_accepted(self, cid, source_id, elapsed_ms, attempt_no):
        rec = self._record(cid)
        if rec['accepted_source_id'] is None:   # first accepted copy wins
            rec['accepted_source_id'] = source_id
            rec['accepted_ms'] = round(elapsed_ms, 3)
            rec['accepted_on_attempt'] = attempt_no

    def record_bad(self, cid, kind):
        rec = self._record(cid)
        if kind == 'duplicate':
            rec['duplicate_copies'] += 1
        elif kind == 'corrupt':
            rec['corrupt_copies'] += 1

    def _totals_by_source(self):
        attempts, timeouts = {}, {}
        for cid in sorted(self.chunk_records):
            rec = self.chunk_records[cid]
            for sid, _ms in rec['attempts']:
                attempts[sid] = attempts.get(sid, 0) + 1
            for sid, n in rec['timeouts'].items():
                timeouts[sid] = timeouts.get(sid, 0) + n
        return attempts, timeouts

    def retry_rows(self, client_number, peer_id):
        """One row per retried chunk (total_attempts >= 2), sorted by chunk_id."""
        rows = []
        for cid in sorted(self.chunk_records):
            rec = self.chunk_records[cid]
            attempts = rec['attempts']
            if len(attempts) < 2:
                continue
            by_source = {}
            for sid, _ms in attempts:
                by_source[sid] = by_source.get(sid, 0) + 1
            accepted_id = rec['accepted_source_id']
            if accepted_id is not None:
                status = 'accepted'
            elif self.max_attempts and len(attempts) >= self.max_attempts:
                status = 'failed_exhausted'
            else:
                status = 'incomplete_at_run_end'
            rows.append(dict(
                client_number=client_number, peer_id=peer_id, chunk_id=cid,
                is_seed_chunk=str(rec['is_seed_chunk']).lower(),
                total_attempts=len(attempts), retry_count=len(attempts) - 1,
                attempts_by_source=format_counts(by_source),
                attempt_history=';'.join(f'{source_label(sid)}@{ms:.3f}ms'
                                          for sid, ms in attempts),
                timeouts_by_source=format_counts(rec['timeouts']),
                accepted_source_id='' if accepted_id is None else accepted_id,
                accepted_source_type=source_label(accepted_id) if accepted_id is not None else '',
                accepted_on_attempt='' if rec['accepted_on_attempt'] is None
                else rec['accepted_on_attempt'],
                first_attempt_ms=attempts[0][1],
                accepted_ms='' if rec['accepted_ms'] is None else rec['accepted_ms'],
                time_to_accept_ms='' if rec['accepted_ms'] is None
                else round(rec['accepted_ms'] - attempts[0][1], 3),
                duplicate_copies=rec['duplicate_copies'],
                corrupt_copies=rec['corrupt_copies'], status=status))
        return rows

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
        attempts_by_source, timeouts_by_source = self._totals_by_source()
        retried = [len(r['attempts']) for r in self.chunk_records.values()
                   if len(r['attempts']) > 1]
        summary = dict(
            result, server_chunks=self.server_chunks, peer_chunks=self.peer_chunks,
            chunks_retried=len(retried),
            total_chunk_retries=sum(n - 1 for n in retried),
            max_retries_per_chunk=max((n - 1 for n in retried), default=0),
            chunk_attempts_by_source=format_counts(attempts_by_source),
            chunk_timeouts_by_source=format_counts(timeouts_by_source),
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
                   'retransmissions', 'invalid_packets',
                   'chunks_retried', 'total_chunk_retries', 'max_retries_per_chunk',
                   'chunk_attempts_by_source', 'chunk_timeouts_by_source')
        row = {name: summary[name] for name in columns}
        for pid in range(1, p.NUM_CLIENTS + 1):
            row[f'peer{pid}_mean_rtt_ms'] = rtt.get(pid)
            row[f'peer{pid}_rtt_samples'] = len(self.samples[pid]) if pid in rtt else None
        self.write_csv(folder / f'{stem}_metrics.csv', list(row), [row])
        self.write_csv(folder / f'{stem}_rtt.csv', ['peer_id', 'elapsed_ms', 'rtt_ms'],
                       self.rtt_rows)
        self.write_csv(folder / f'{stem}_retry_report.csv', list(RETRY_FIELDS),
                       self.retry_rows(result.get('client_number'),
                                       result.get('peer_id')))
        return summary

    @staticmethod
    def write_csv(path, fields, rows):
        with path.open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
