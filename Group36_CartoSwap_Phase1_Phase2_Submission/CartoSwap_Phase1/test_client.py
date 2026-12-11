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

    def deliver(self, sock, kind, sender, payload, flags=0):
        sock.sendto(p.pack(kind, 1, sender, payload, flags), self.destination)
        self.assertTrue(select.select([self.client.sock], [], [], 1)[0])
        self.client.receive()

    def join(self):
        self.deliver(self.server, p.PEER_LIST, 0,
                     p.peer_list_payload(1, [(2, *self.peer.getsockname())]))

    def test_reordered_data_and_duplicate_with_malformed_corrupt_and_spoofed_input(self):
        self.join()
        address = self.server.getsockname()
        for cid in (0, 1):
            self.client.request_chunk(cid, address, p.now())
        data = p.chunk_data_payload(0, p.make_chunk(0))
        self.deliver(self.stranger, p.CHUNK_DATA, 0, data)
        self.deliver(self.server, p.CHUNK_DATA, 0, data[:-1])
        self.deliver(self.server, p.CHUNK_DATA, 0, data[:-1] + bytes([data[-1] ^ 1]))
        self.assertEqual(self.client.have, {})
        self.deliver(self.server, p.CHUNK_DATA, 0, p.chunk_data_payload(1, p.make_chunk(1)))
        self.deliver(self.server, p.CHUNK_DATA, 0, data)
        self.deliver(self.server, p.CHUNK_DATA, 0, data)
        self.assertEqual(list(self.client.have), [1, 0])
        self.assertFalse(self.client.pending)
        self.assertEqual(self.client.stats['invalid_packets'], 3)
        self.assertEqual(self.client.stats['duplicate_chunk_count'], 1)
        self.assertEqual(self.client.metrics.server_chunks, 2)

    def test_bitmap_repair_rtt_and_last_resort(self):
        self.join()
        self.deliver(self.peer, p.CHUNK_BITMAP, 2, p.bitmap_pack({64}), p.FLAG_DELTA)
        self.deliver(self.peer, p.CHUNK_BITMAP, 2, p.bitmap_pack({64, 65, 66}))
        self.deliver(self.peer, p.CHUNK_BITMAP, 2, p.bitmap_pack({64}))
        peer = self.client.peers[2]
        self.assertEqual(peer.chunks, {64, 65, 66})
        peer.probe = p.now_us()
        payload = p.heartbeat_payload(peer.probe)
        self.deliver(self.peer, p.PEER_HEARTBEAT, 2, payload, p.FLAG_REPLY)
        self.deliver(self.peer, p.PEER_HEARTBEAT, 2, payload, p.FLAG_REPLY)
        self.assertEqual(len(self.client.metrics.samples[2]), 1)
        now = p.now()
        self.assertEqual(self.client.choose_source(64, now), peer.address)
        self.client.request_chunk(64, peer.address, now)
        self.assertEqual(self.client.choose_source(64, now + self.client.PEER_TIMEOUT),
                         self.server.getsockname())

    def test_no_tracker_records_failure_and_clears_stale_map(self):
        out = Path(self.client.args.output_dir)
        binary = out / 'client1_map.bin'
        binary.write_bytes(b'stale')
        with self.assertRaisesRegex(TimeoutError, 'no valid PEER_LIST'):
            self.client.run()
        self.assertFalse(binary.exists())
        self.assertIn('no valid PEER_LIST', (out / 'client1_metrics.csv').read_text())


class MapDigestTests(unittest.TestCase):
    def test_map_complete_digest_validation(self):
        good = p.map_complete_payload(1234, p.expected_map_digest())
        msg = p.unpack(p.pack(p.MAP_COMPLETE, 1, 1, good))
        self.assertTrue(p.payload_ok(msg))
        self.assertEqual(p.parse_map_complete(msg.payload), 1234)
        self.assertEqual(p.parse_map_digest(msg.payload), p.expected_map_digest())
        bad = p.map_digest([p.make_chunk(i) for i in range(255)] + [b'x' * p.CHUNK_SIZE])
        self.assertNotEqual(bad, p.expected_map_digest())
        short = p.unpack(p.pack(p.MAP_COMPLETE, 1, 1, good[:4]))
        self.assertFalse(p.payload_ok(short))


if __name__ == '__main__':
    unittest.main()
