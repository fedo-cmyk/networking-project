import argparse
import signal
import socket
import time
from pathlib import Path

# protocol.py feeh shakl el packets, anwa3 el messages,
# w el functions elly bet7awwel el data le/from bytes.
import protocol as p


# 0.0.0.0 ya3ny el server yest2bel 3ala ay network interface fel device.
HOST = '0.0.0.0'

# Taqdeer le overhead bta3 IPv4 (20 bytes) + UDP (8 bytes).Ben7esbo ma3 7agm el packet 3ashan el rate limit ye7seb network traffic.
NETWORK_OVERHEAD = 28

# 6000 bytes/second = 48000 bits/second = 48 kbps,fa nefdal ta7t el limit el matloob (50 kbps).
RATE_BYTES_PER_SEC = 6000

# Law mawsalnash ay activity men peer le aktar men 3 seconds,ne3tabro inactive w nesheelo men el registry.
PEER_TIMEOUT = 3.0

# recvfrom hayestanna 0.25 second bas, 3ashan el loop
# terga3 techeck el dead peers w law el server matloob ye2af.
RECV_TIMEOUT = 0.25

# Digest el map el sa7: met7aseb men kol el 256 chunks bel tartib.
# Ben2arno bel digest elly el client hayeb3ato fe MAP_COMPLETE.
EXPECTED_DIGEST = p.expected_map_digest()


def main():
    # Options momken netghayyerha men el command line.
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=p.SERVER_PORT)
    parser.add_argument('--log-dir', type=Path, default=Path('logs'))
    parser.add_argument('--rate', type=float, default=RATE_BYTES_PER_SEC)
    parser.add_argument('--peer-timeout', type=float, default=PEER_TIMEOUT)
    args = parser.parse_args()

    # Ne3mel folder lel logs law mesh mawgood.
    # PacketLog hayekteb kol packet sent/received fe CSV file.
    args.log_dir.mkdir(parents=True, exist_ok=True)
    log = p.PacketLog(str(args.log_dir / 'server_packets.csv'))

    # peer_id -> (ip, listening_port) .Da el tracker/registry elly be3arref el clients 3ala ba3d.
    peers = {}

    # (ip, listening_port) -> peer_id
    # Reverse lookup 3ashan ne3raf el ID men el address.
    ids_by_address = {}

    # peer_id -> a5er wa2t shofna feeh activity men el peer.
    last_seen = {}

    # peer_id -> completion time in ms.Ben7ot el peer mara wa7da bas ba3d valid MAP_COMPLETE.
    completed = {}

    # Sequence number lel packets elly el server beyeb3atha.
    seq = 0

    # El loop hayefdal shaghala le7ad ma signal te2ol stop.
    running = True

    # A2rab wa2t masmoo7 neb3at feeh packet gaya, 3ashan ne7a2e2 el server bandwidth throttle.
    next_send_time = p.now()

    # AF_INET = IPv4, SOCK_DGRAM = UDP.
    # UDP mafeehosh listen/accept zay TCP; benest2bel datagrams b recvfrom.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    # Yesma7 ne3eed estekhdam el address/port bsohola ba3d restart.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    # El server hayest2bel 3ala el port el mo7addad (default 9000).
    sock.bind((HOST, args.port))
    sock.settimeout(RECV_TIMEOUT)

    def handle_stop(signum, frame):
        nonlocal running
        # Lamma yegy Ctrl+C aw termination signal,
        # ne5ally el loop tekhlas w el finally ye2fel el resources.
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

        # Kol packet tal3a leha sequence number gdeed.El mask bey5ally el raqam fe range 32-bit w yelef ba3d el maximum.
        seq = (seq + 1) & 0xFFFFFFFF

        # p.pack beyebny el custom 12-byte header + payload. SERVER_ID = 0 3ashan el mosta2bel ye3raf en el sender server.
        packet = p.pack(kind, seq, p.SERVER_ID, payload, flags)

        # Ben7seb 7agm el packet ma3 taqdeer IP/UDP overhead. El 7agm da howa elly hayet7aseb 3ala el bandwidth.
        total_size = len(packet) + NETWORK_OVERHEAD

        now = p.now()

        # Law lesa ma-geesh dor el packet de, nestanna. Da el rate limiter: el server ma-yeb3atsh packets wara ba3d
        # b sor3a a3la men el rate elly e7na 7adadnah.
        if now < next_send_time:
            time.sleep(next_send_time - now)

        try:
            # UDP sendto beyeb3at packet lel IP/port el matloob.
            sock.sendto(packet, destination)
        except OSError:
            # Law el send feshlet, ma-nesagelhash ka send nage7.
            return 0

        sent_at = p.now()

        # Nekteb el packet fe server_packets.csv.
        # note momken teb2a 'seed' aw 'fallback' lel chunks.
        log.log('send', packet, destination, note)

        # El packet el gaya ta5od "wa2t" monaseb le 7agm de: seconds needed = total bytes / bytes per second.
        next_send_time = (
            max(sent_at, next_send_time)
            + total_size / args.rate
        )

        return len(packet)

    def build_peer_list(exclude_id):
        # Nebny list bel peers el active, morataba bel ID,
        # men gheir el client elly haneb3atlo el list.
        return [
            (pid, ip, port)
            for pid, (ip, port) in sorted(peers.items())
            if pid != exclude_id
        ]

    def prune_dead_peers():
        now = p.now()

        # Ay peer a5er activity leeh a2dam men el timeout yeb2a dead.
        # list(...) bet5ally el iteration 3ala snapshot men el entries.
        dead = [
            pid for pid, ts in list(last_seen.items())
            if now - ts > args.peer_timeout
        ]

        for pid in dead:
            # Nesheelo men kol el lookup tables,
            # 3ashan ma-yetb3atsh ka peer active fel PEER_LIST el gaya.
            addr = peers.pop(pid, None)
            last_seen.pop(pid, None)

            if addr is not None:
                ids_by_address.pop(addr, None)

            print(f'Removed dead peer {pid} ({addr})', flush=True)

    def touch_peer(peer_id, address):
        # Nesaagel aw ne7addeth 3onwan el peer w a5er activity leeh.
        peers[peer_id] = address
        ids_by_address[address] = peer_id
        last_seen[peer_id] = p.now()

    def resolve_peer_id(source, claimed_id):
        # Awalan ne7awel ne3raf el peer men source address bta3 el packet.
        pid = ids_by_address.get(source)

        if pid is not None:
            return pid

        # Law el source port mo5talef, momken ne2bal claimed ID
        # law el ID already registered w source IP nafs registered IP.
        # Da lookup/validation bas, mesh cryptographic authentication.
        if claimed_id in peers and peers[claimed_id][0] == source[0]:
            return claimed_id

        # Packet men sender mesh ma3roof.
        return None

    try:
        while running:
            # Necheck law fe peers ba2et inactive abl ma nest2bel packet gdeeda.
            prune_dead_peers()

            try:
                # data = bytes el packet, source = (IP, source port).
                data, source = sock.recvfrom(2048)

            except socket.timeout:
                # Mafeesh packet fel 0.25 second.
                # Nerg3 lel loop 3ashan necheck timeouts tani.
                continue

            except ConnectionResetError:
                # Momken te7sal fe ba3d el environments, fa nekammel.
                continue

            except OSError:
                # Law el socket et2afel 3ashan el server beywa2af,
                # ne5rog. Gheir keda nekammel el loop.
                if not running:
                    break
                continue

            # Nesagel el packet elly weslet, 7atta abl validation.
            log.log('recv', data, source)

            # unpack yefok el header w yecheck magic/version/length.
            # payload_ok yecheck el payload size 7asab message type.
            msg = p.unpack(data)

            if msg is None or not p.payload_ok(msg):
                print(f'Invalid packet from {source}', flush=True)
                continue

            if msg.type == p.INIT:
                # Client 3ayez yesagel nafsu aw ye3mel refresh lel peer list.
                prune_dead_peers()

                # INIT payload feeh el port elly el client beyest2bel 3aleeh,
                # w momken requested ID fe Phase 2.
                listen_port, want_id = p.parse_init_ex(msg.payload)

                # Na5od IP men el UDP source, w el listening port men payload.
                address = (source[0], listen_port)

                # Law el address mawgood abl keda, da retry/refresh,
                # fa ne7afez 3ala nafs el peer ID.
                is_new = address not in ids_by_address

                if not is_new:
                    peer_id = ids_by_address[address]
                else:
                    # Law talab ID men 1 le 4 w lesa free, neddeeholo.
                    if 1 <= want_id <= p.NUM_CLIENTS and want_id not in peers:
                        peer_id = want_id
                    else:
                        # Gheir keda neddeeh awel ID fady.
                        free_ids = [
                            pid for pid in range(1, p.NUM_CLIENTS + 1)
                            if pid not in peers
                        ]

                        # El session supports 4 active clients.
                        if not free_ids:
                            print('Client limit reached', flush=True)
                            continue

                        peer_id = free_ids[0]

                touch_peer(peer_id, address)

                # Neb3atlo ID bta3o + el peers el ma3rofeen 7alyan.
                # El reply yerga3 le source elly ba3at INIT.
                send(
                    p.PEER_LIST,
                    p.peer_list_payload(peer_id, build_peer_list(peer_id)),
                    source
                )

                if is_new:
                    print(
                        f'INIT from {address} assigned peer {peer_id}',
                        flush=True
                    )

            elif msg.type == p.PEER_HEARTBEAT:
                # El heartbeat betwarreena en el peer lesa active.
                peer_id = resolve_peer_id(source, msg.peer_id)

                if peer_id is not None:
                    touch_peer(peer_id, peers[peer_id])

                # Law de ping mesh reply, nerod b nafs timestamp
                # w FLAG_REPLY. El sender yehseb RTT men sa3to howa.
                if not p.is_reply(msg):
                    send(
                        p.PEER_HEARTBEAT,
                        msg.payload,
                        source,
                        flags=p.FLAG_REPLY
                    )

            elif msg.type == p.CHUNK_REQ:
                # Client beyotlob chunk men el server.
                # Lazem yekoon peer registered.
                peer_id = resolve_peer_id(source, msg.peer_id)

                if peer_id is None:
                    print(f'Unregistered request from {source}', flush=True)
                    continue

                touch_peer(peer_id, peers[peer_id])

                # CHUNK_REQ payload feeh 2 bytes = chunk ID.
                chunk_id = p.parse_chunk_id(msg.payload)

                # El valid IDs men 0 le 255.
                if not 0 <= chunk_id < p.NUM_CHUNKS:
                    continue

                # Seed = chunk men el initial slice el mo5assasa lel peer.
                # Fallback = chunk bara el slice bas el server hayeb3atha
                # law etlobet. El far2 hena fel log, mesh refusal.
                note = 'seed' if chunk_id in p.slice_of(peer_id) else 'fallback'

                # make_chunk beyewalled nafs el 48 bytes lel chunk ID
                # 3ala ay device, fa el client ye2dar yeverify el data.
                payload = p.chunk_data_payload(
                    chunk_id,
                    p.make_chunk(chunk_id)
                )

                # Kol CHUNK_DATA btemor men send(), fa 3aleha throttle.
                send(p.CHUNK_DATA, payload, source, note=note)

                print(
                    f'Sent chunk {chunk_id} ({note}) to peer {peer_id} ({source})',
                    flush=True
                )

            elif msg.type == p.MAP_COMPLETE:
                # Client bey2ol: ana gama3t el 256 chunks.
                peer_id = resolve_peer_id(source, msg.peer_id)

                if peer_id is None:
                    print(f'Unregistered MAP_COMPLETE from {source}', flush=True)
                    continue

                touch_peer(peer_id, peers[peer_id])

                # Awel 4 bytes fel payload = completion time in milliseconds.
                elapsed_ms = p.parse_map_complete(msg.payload)

                # El 16 bytes el ba3deha = digest el map.
                # Ne2arno bel expected digest elly el server 7asebo.
                if p.parse_map_digest(msg.payload) != EXPECTED_DIGEST:
                    print(
                        f'MAP_COMPLETE from peer {peer_id}: map digest INVALID',
                        flush=True
                    )
                    continue

                # Law el client ba3at MAP_COMPLETE aktar men mara,
                # ne7sebo completed mara wa7da bas.
                if peer_id not in completed:
                    completed[peer_id] = elapsed_ms

                    print(
                        f'MAP_COMPLETE from peer {peer_id} in {elapsed_ms} ms, '
                        f'map digest VALID '
                        f'({len(completed)}/{p.NUM_CLIENTS} done)',
                        flush=True
                    )

            else:
                # CHUNK_BITMAP mathalan beta7sal bein el clients,
                # fa el server ma3andosh handler leha hena.
                peer_id = resolve_peer_id(source, msg.peer_id)

                if peer_id is not None:
                    touch_peer(peer_id, peers[peer_id])

                print(
                    f'Ignoring unsupported message {p.type_name(msg.type)}',
                    flush=True
                )

    finally:
        # 7atta law el loop etwa2afet aw 7asal error,
        # ne2fel el CSV file wel UDP socket.
        log.close()
        sock.close()

        print(
            f'Server stopped (completed peers: {len(completed)}/{p.NUM_CLIENTS})',
            flush=True
        )


# El main() yeshteghal bas law shaghallna server.py directly,
# mesh law file tani 3emel import lel module.
if __name__ == '__main__':
    main()
