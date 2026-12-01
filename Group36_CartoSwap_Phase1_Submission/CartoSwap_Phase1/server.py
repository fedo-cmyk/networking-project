import argparse
import signal
import socket
import time
from pathlib import Path

import protocol as p


HOST = '0.0.0.0'
NETWORK_OVERHEAD = 28
RATE_BYTES_PER_SEC = 6000
PEER_TIMEOUT = 2.5
RECV_TIMEOUT = 0.25


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=p.SERVER_PORT)
    parser.add_argument('--log-dir', type=Path, default=Path('logs'))
    parser.add_argument('--rate', type=float, default=RATE_BYTES_PER_SEC)
    parser.add_argument('--peer-timeout', type=float, default=PEER_TIMEOUT)
    args = parser.parse_args()

    args.log_dir.mkdir(parents=True, exist_ok=True)
    log = p.PacketLog(str(args.log_dir / 'server_packets.csv'))

    peers = {}
    ids_by_address = {}
    last_seen = {}
    completed = {}
    seq = 0
    running = True

    next_send_time = p.now()

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((HOST, args.port))
    sock.settimeout(RECV_TIMEOUT)

    def handle_stop(signum, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    print(
        f'Server listening on UDP port {args.port} '
        f'(rate={args.rate:.0f} B/s, peer_timeout={args.peer_timeout}s)',
        flush=True
    )

    def send(kind, payload, destination, flags=0, note=''):
        nonlocal seq, next_send_time

        seq += 1
        packet = p.pack(kind, seq, p.SERVER_ID, payload, flags)
        total_size = len(packet) + NETWORK_OVERHEAD

        now = p.now()
        if now < next_send_time:
            time.sleep(next_send_time - now)

        try:
            sock.sendto(packet, destination)
        except OSError:
            return 0

        sent_at = p.now()
        log.log('send', packet, destination, note)

        next_send_time = (
            max(sent_at, next_send_time)
            + total_size / args.rate
        )
        return len(packet)

    def build_peer_list(exclude_id):
        return [
            (pid, ip, port)
            for pid, (ip, port) in sorted(peers.items())
            if pid != exclude_id
        ]

    def prune_dead_peers():
        now = p.now()
        dead = [
            pid for pid, ts in list(last_seen.items())
            if now - ts > args.peer_timeout
        ]
        for pid in dead:
            addr = peers.pop(pid, None)
            last_seen.pop(pid, None)
            print(f'Removed dead peer {pid} ({addr})', flush=True)

    def touch_peer(peer_id, address):
        if peers.get(peer_id) not in (None, address):
            return False
        peers[peer_id] = address
        ids_by_address[address] = peer_id
        last_seen[peer_id] = p.now()
        return True

    def resolve_peer_id(source, claimed_id):
        pid = ids_by_address.get(source)
        if pid is not None and peers.get(pid) in (None, source):
            return pid
        if claimed_id in peers and peers[claimed_id][0] == source[0]:
            return claimed_id
        return None

    try:
        while running:
            prune_dead_peers()

            try:
                data, source = sock.recvfrom(2048)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                if not running:
                    break
                continue

            log.log('recv', data, source)

            msg = p.unpack(data)
            if msg is None or not p.payload_ok(msg):
                print(f'Invalid packet from {source}', flush=True)
                continue

            if msg.type == p.INIT:
                prune_dead_peers()
                listen_port, want_id = p.parse_init_ex(msg.payload)
                address = (source[0], listen_port)

                existing_id = ids_by_address.get(address)
                if existing_id is not None and peers.get(existing_id) in (None, address):
                    peer_id = existing_id
                else:
                    if 1 <= want_id <= p.NUM_CLIENTS and want_id not in peers:
                        peer_id = want_id
                    else:
                        free_ids = [
                            pid for pid in range(1, p.NUM_CLIENTS + 1)
                            if pid not in peers
                        ]
                        if not free_ids:
                            print('Client limit reached', flush=True)
                            continue
                        peer_id = free_ids[0]

                touch_peer(peer_id, address)

                send(
                    p.PEER_LIST,
                    p.peer_list_payload(peer_id, build_peer_list(peer_id)),
                    source
                )

                print(
                    f'INIT from {address} assigned peer {peer_id}',
                    flush=True
                )

            elif msg.type == p.PEER_HEARTBEAT:
                peer_id = resolve_peer_id(source, msg.peer_id)
                if peer_id is not None:
                    touch_peer(peer_id, peers.get(peer_id, source))

                if not p.is_reply(msg):
                    send(
                        p.PEER_HEARTBEAT,
                        msg.payload,
                        source,
                        flags=p.FLAG_REPLY
                    )

            elif msg.type == p.CHUNK_REQ:
                peer_id = resolve_peer_id(source, msg.peer_id)
                if peer_id is None:
                    print(f'Unregistered request from {source}', flush=True)
                    continue

                touch_peer(peer_id, peers.get(peer_id, source))
                chunk_id = p.parse_chunk_id(msg.payload)

                if not 0 <= chunk_id < p.NUM_CHUNKS:
                    continue

                note = 'seed' if chunk_id in p.slice_of(peer_id) else 'fallback'
                payload = p.chunk_data_payload(
                    chunk_id,
                    p.make_chunk(chunk_id)
                )
                send(p.CHUNK_DATA, payload, source, note=note)

                print(
                    f'Sent chunk {chunk_id} ({note}) to peer {peer_id} ({source})',
                    flush=True
                )

            elif msg.type == p.MAP_COMPLETE:
                peer_id = resolve_peer_id(source, msg.peer_id)
                if peer_id is None:
                    print(f'Unregistered MAP_COMPLETE from {source}', flush=True)
                    continue

                touch_peer(peer_id, peers.get(peer_id, source))
                elapsed_ms = p.parse_map_complete(msg.payload)

                if peer_id not in completed:
                    completed[peer_id] = elapsed_ms
                    print(
                        f'MAP_COMPLETE from peer {peer_id} in {elapsed_ms} ms '
                        f'({len(completed)}/{p.NUM_CLIENTS} done)',
                        flush=True
                    )

                if not p.is_reply(msg):
                    send(
                        p.MAP_COMPLETE,
                        msg.payload,
                        source,
                        flags=p.FLAG_REPLY
                    )

            else:
                peer_id = resolve_peer_id(source, msg.peer_id)
                if peer_id is not None:
                    touch_peer(peer_id, peers.get(peer_id, source))
                print(
                    f'Ignoring unsupported message {p.type_name(msg.type)}',
                    flush=True
                )

    finally:
        log.close()
        sock.close()
        print(
            f'Server stopped (completed peers: {len(completed)}/{p.NUM_CLIENTS})',
            flush=True
        )


if __name__ == '__main__':
    main()
