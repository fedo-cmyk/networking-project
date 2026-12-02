import select
import socket
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import protocol as p
from client import FullMapClient, arguments
from run_baseline import free_port


class FullMapClientTests(unittest.TestCase):
    def setUp(self):
        self.server = self.endpoint()
        self.peer = self.endpoint()
        self.stranger = self.endpoint()
        workdir = TemporaryDirectory()
        self.addCleanup(workdir.cleanup)
        args = arguments(['1', '--full-map', '--server-port', str(self.server.getsockname()[1]),
                          '--listen-port', str(free_port()), '--output-dir', workdir.name,
                          '--log-dir', workdir.name, '--attempts', '2', '--timeout', '0.02'])
        self.client = FullMapClient(args)
        self.addCleanup(self.client.close)
        self.destination = ('127.0.0.1', self.client.listen_port)
        self.client.started = p.now()

    def endpoint(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(sock.close)
        sock.bind(('127.0.0.1', 0))
        return sock

    def deliver(self, sock, kind, sender, payload, flags=0, seq=1):
        sock.sendto(p.pack(kind, seq, sender, payload, flags), self.destination)
        self.assertTrue(select.select([self.client.sock], [], [], 1)[0])
        self.client.receive()

    def join(self):
        self.deliver(self.server, p.PEER_LIST, 0,
                     p.peer_list_payload(1, [(2, *self.peer.getsockname())]))

    def test_reordered_data_and_duplicate_with_malformed_corrupt_and_spoofed_input(self):
        self.join()
        self.client.schedule()
        scheduler = self.client.scheduler
        data = p.chunk_data_payload(0, p.make_chunk(0))
        self.deliver(self.stranger, p.CHUNK_DATA, 0, data)
        self.deliver(self.server, p.CHUNK_DATA, 0, data[:-1])
        self.deliver(self.server, p.CHUNK_DATA, 0, data[:-1] + bytes([data[-1] ^ 1]))
        self.assertEqual(scheduler.have, {})
        self.deliver(self.server, p.CHUNK_DATA, 0, p.chunk_data_payload(1, p.make_chunk(1)))
        self.deliver(self.server, p.CHUNK_DATA, 0, data)
        self.deliver(self.server, p.CHUNK_DATA, 0, data)
        self.assertEqual(list(scheduler.have), [1, 0])
        self.assertNotIn(0, scheduler.pending)
        self.assertNotIn(1, scheduler.pending)
        self.assertEqual(self.client.stats['invalid_packets'], 3)
        self.assertEqual(scheduler.metrics()['duplicate_chunk_count'], 1)
        self.assertEqual(scheduler.metrics()['chunks_from_server'], 2)

    def test_bitmap_repair_rtt_and_last_resort(self):
        self.join()
        self.deliver(self.peer, p.CHUNK_BITMAP, 2, p.bitmap_pack({64}), p.FLAG_DELTA, seq=2)
        self.deliver(self.peer, p.CHUNK_BITMAP, 2, p.bitmap_pack({64, 65, 66}), seq=3)
        self.deliver(self.peer, p.CHUNK_BITMAP, 2, p.bitmap_pack({64}), seq=1)
        peers = self.client.peer_table
        scheduler = self.client.scheduler
        self.assertTrue(all(peers.has_chunk(2, cid) for cid in (64, 65, 66)))
        self.assertIn(2, peers.due_for_ping())
        payload = p.heartbeat_payload(peers.new_ping(2))
        self.deliver(self.peer, p.PEER_HEARTBEAT, 2, payload, p.FLAG_REPLY)
        self.deliver(self.peer, p.PEER_HEARTBEAT, 2, payload, p.FLAG_REPLY)
        self.assertEqual(len(self.client.metrics.rtt_rows), 1)
        requests = scheduler.next_requests()
        self.assertTrue(any(r.peer_id == 2 and r.chunk_id == 64 for r in requests))
        self.deliver(self.peer, p.CHUNK_DATA, 2, p.chunk_data_payload(90, p.make_chunk(90)))
        self.assertNotIn(90, scheduler.have)
        now = p.now()
        for step in range(peers.dead_after):
            peers.now = lambda step=step: now + step
            peers.new_ping(2)
            peers.now = lambda step=step: now + step + peers.ping_timeout + 0.01
            dead = peers.tick()
        self.assertEqual(dead, [2])
        self.assertIn(64, scheduler.on_peers_dead(dead))
        scheduler.now = peers.now
        # Clear the seed window so the next schedule can use a server slot for fallback.
        for cid in p.slice_of(1):
            scheduler.have[cid] = p.make_chunk(cid)
            scheduler.pending.pop(cid, None)
        requests = scheduler.next_requests()
        self.assertTrue(any(r.peer_id == p.SERVER_ID and r.chunk_id >= p.SLICE_SIZE
                            for r in requests))

    def test_no_tracker_records_failure_and_clears_stale_map(self):
        out = Path(self.client.args.output_dir)
        binary = out / 'client1_map.bin'
        binary.write_bytes(b'stale')
        with self.assertRaisesRegex(TimeoutError, 'no valid PEER_LIST'):
            self.client.run()
        self.assertFalse(binary.exists())
        self.assertIn('no valid PEER_LIST', (out / 'client1_metrics.csv').read_text())


if __name__ == '__main__':
    unittest.main()
