"""Capture four-client Phase 2 scenarios in an isolated Linux network namespace."""

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import time

import protocol as p
from run_baseline import LIMIT_KBPS, LIMIT_MS, server_stats


HERE = Path(__file__).resolve().parent
SCENARIOS = ('baseline', 'moderate-loss', 'asymmetric-delay', 'peer-churn', 'duplicate-reorder')
NETEM_SEED = '361'
LINKTYPE_OFFSET = {0: 4, 1: 14, 101: 0, 113: 16, 276: 20}


def churn_worker():
    from client import FullMapClient, main

    receive = FullMapClient.receive

    def stop_at_half(client):
        receive(client)
        if len(client.have) == p.NUM_CHUNKS // 2:
            # Stop at the exact count so the monitor can deliver the hard kill without a race.
            os.kill(os.getpid(), signal.SIGSTOP)

    FullMapClient.receive = stop_at_half
    sys.exit(main())


def fallback_tracker():
    import server

    # Use the repository's real tracker and rate limiter with the Phase 2 fallback rule.
    server.p.slice_of = lambda peer_id: range(p.NUM_CHUNKS)
    server.main()


def pcap_server_peak_kbps(path, port=p.SERVER_PORT):
    """Peak 1-second rate of server->client UDP traffic (IP+UDP headers included), read from the pcap."""
    import struct
    data = Path(path).read_bytes()
    if len(data) < 24:
        return None
    endian = '<' if data[:4] in (b'\xd4\xc3\xb2\xa1', b'\x4d\x3c\xb2\xa1') else '>'
    scale = 1e-9 if data[:4] in (b'\x4d\x3c\xb2\xa1', b'\xa1\xb2\x3c\x4d') else 1e-6
    offset = LINKTYPE_OFFSET.get(struct.unpack(endian + 'I', data[20:24])[0], 14)
    sends, pos = [], 24
    while pos + 16 <= len(data):
        sec, frac, caplen, _ = struct.unpack(endian + 'IIII', data[pos:pos + 16])
        frame = data[pos + 16:pos + 16 + caplen]
        pos += 16 + caplen
        ip = frame[offset:]
        if len(ip) < 28 or ip[0] >> 4 != 4 or ip[9] != 17:
            continue
        ihl = (ip[0] & 15) * 4
        if struct.unpack('!H', ip[ihl:ihl + 2])[0] == port:
            sends.append((sec + frac * scale, struct.unpack('!H', ip[2:4])[0]))
    peak = window = left = 0
    for t, size in sends:
        window += size
        while t - sends[left][0] >= 1.0:
            window -= sends[left][1]
            left += 1
        peak = max(peak, window)
    return round(peak * 8 / 1000.0, 3)


def run_tc(command, log):
    """Run one tc command; if this iproute2/kernel rejects 'seed', retry without it and say so."""
    print(shlex.join(command), file=log, flush=True)
    result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
    if result.returncode and 'seed' in command:
        plain = command[:command.index('seed')]
        print('# seed not supported here, retrying without it:', shlex.join(plain), file=log, flush=True)
        result = subprocess.run(plain, stdout=log, stderr=subprocess.STDOUT)
    if result.returncode:
        raise subprocess.CalledProcessError(result.returncode, command)


def setup_network(scenario, root):
    commands = [['ip', 'link', 'set', 'lo', 'up']]
    loss_setup = ['tc', 'qdisc', 'replace', 'dev', 'lo', 'root']
    if scenario == 'moderate-loss':
        commands.append(loss_setup + ['netem', 'loss', '5%', 'seed', NETEM_SEED])
    if scenario == 'asymmetric-delay':
        commands.extend([
            loss_setup + ['handle', '1:', 'prio', 'bands', '3', 'priomap'] + ['0'] * 16,
            ['tc', 'qdisc', 'replace', 'dev', 'lo', 'parent', '1:3', 'handle', '30:',
             'netem', 'delay', '100ms', '20ms', 'seed', NETEM_SEED],
        ])
        for port in (5001, 5002):
            commands.append(['tc', 'filter', 'add', 'dev', 'lo', 'protocol', 'ip',
                             'parent', '1:', 'prio', '1', 'u32', 'match', 'ip', 'protocol',
                             '17', '0xff', 'match', 'ip', 'sport', str(port), '0xffff',
                             'flowid', '1:3'])
    if scenario == 'duplicate-reorder':
        # Only client-originated packets (sport 5001-5004) are duplicated/reordered, so the server's 50 kbps stays intact.
        commands.extend([
            loss_setup + ['handle', '1:', 'prio', 'bands', '3', 'priomap'] + ['0'] * 16,
            ['tc', 'qdisc', 'replace', 'dev', 'lo', 'parent', '1:3', 'handle', '30:', 'netem', 'delay', '10ms',
             'reorder', '25%', '50%', 'duplicate', '5%', 'seed', NETEM_SEED],
        ])
        for port in (5001, 5002, 5003, 5004):
            commands.append(['tc', 'filter', 'add', 'dev', 'lo', 'protocol', 'ip',
                             'parent', '1:', 'prio', '1', 'u32', 'match', 'ip', 'protocol',
                             '17', '0xff', 'match', 'ip', 'sport', str(port), '0xffff',
                             'flowid', '1:3'])
    with (root / 'netem_commands.txt').open('w', encoding='utf-8') as log:
        for command in commands:
            run_tc(command, log)


def launch(command, console, processes):
    with console.open('w', encoding='utf-8') as stream:
        proc = subprocess.Popen(command, cwd=HERE, stdout=stream, stderr=subprocess.STDOUT)
    processes.append(proc)
    return proc


def wait_ready(proc, console, marker):
    deadline = time.monotonic() + 6
    while proc.poll() is None and time.monotonic() < deadline:
        if marker in subprocess.run(['cat', str(console)], capture_output=True, text=True).stdout:
            return
        time.sleep(0.01)
    raise RuntimeError(f'Expected {marker!r} in {console}')


def monitor(clients, logs, results, churn):
    deadline = time.monotonic() + 38
    target = clients[1]
    killed = False
    accepted = 0
    with (logs / 'client2_packets.csv').open(encoding='utf-8') as log:
        while any(proc.poll() is None for proc in clients):
            if time.monotonic() >= deadline:
                raise TimeoutError('scenario did not finish within 38 seconds')
            if churn and not killed and target.poll() is None:
                accepted += sum(',accepted_chunk=' in line for line in log.readlines())
                if accepted >= p.NUM_CHUNKS // 2:
                    target.kill()
                    target.wait()
                    killed = True
                    (results / 'churn_event.json').write_text(
                        json.dumps(dict(client_number=2, threshold_chunks=p.NUM_CHUNKS // 2,
                                        observed_chunks_before_kill=accepted,
                                        exit_code=target.returncode), indent=2) + '\n',
                        encoding='utf-8')
            time.sleep(0.002)
    return killed


def verify_outputs(root, scenario, clients, killed):
    results = root / 'results'
    rows = []
    ok = killed or scenario != 'peer-churn'
    expected = hashlib.sha256(b''.join(p.make_chunk(cid) for cid in range(p.NUM_CHUNKS))).hexdigest()
    for n, proc in enumerate(clients, 1):
        if n == 2 and killed:
            continue
        summary_path = results / f'client{n}_summary.json'
        if not summary_path.exists():
            ok = False
            continue
        summary = json.loads(summary_path.read_text(encoding='utf-8'))
        with (results / f'client{n}_metrics.csv').open(newline='', encoding='utf-8') as stream:
            rows.extend(csv.DictReader(stream))
        binary = results / f'client{n}_map.bin'
        ok &= (proc.returncode == 0 and summary['status'] == 'ok' and
               summary['chunks_received'] == p.NUM_CHUNKS and summary['peer_chunks'] > 0 and
               summary['sha256'] == expected and binary.exists() and
               hashlib.sha256(binary.read_bytes()).hexdigest() == expected)
        if scenario == 'baseline':
            ok &= (summary['completion_time_ms'] or float('inf')) < LIMIT_MS
    stats = server_stats(root / 'logs')
    ok &= stats['peak_kbps'] <= LIMIT_KBPS
    pcap_peak = pcap_server_peak_kbps(root / 'pcaps' / 'cartoswap.pcap')
    ok &= pcap_peak is not None and pcap_peak <= LIMIT_KBPS
    survivors = len(clients) - (1 if killed else 0)
    ok &= (root / 'logs' / 'server_console.txt').read_text(encoding='utf-8').count('map digest VALID') == survivors
    if rows:
        with (results / 'measurements.csv').open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    (results / 'acceptance.json').write_text(
        json.dumps(dict(scenario=scenario, passed=ok, churn_killed=killed,
                        server_peak_kbps=stats['peak_kbps'], server_peak_kbps_pcap=pcap_peak,
                        netem_seed=NETEM_SEED,
                        exit_codes=[proc.returncode for proc in clients]), indent=2) + '\n',
        encoding='utf-8')
    return ok


def run(args, root):
    logs = root / 'logs'
    results = root / 'results'
    pcaps = root / 'pcaps'
    for folder in (logs, results, pcaps):
        folder.mkdir(parents=True)
    setup_network(args.scenario, root)
    processes = []
    clients = []
    try:
        capture_log = logs / 'capture.txt'
        capture = launch(['tcpdump', '-i', 'lo', '-U', '-s', '0', '-w', str(pcaps / 'cartoswap.pcap'),
                          'udp and (port 9000 or portrange 5001-5004)'], capture_log, processes)
        wait_ready(capture, capture_log, 'listening on')
        server_log = logs / 'server_console.txt'
        server_entry = [str(args.server)]
        if args.test_fallback:
            server_entry = ['-c', 'from verify_client import fallback_tracker; fallback_tracker()']
        server = launch([sys.executable, '-u', *server_entry, '--log-dir', str(logs)],
                        server_log, processes)
        wait_ready(server, server_log, 'listening')
        for n in range(1, p.NUM_CLIENTS + 1):
            client_log = logs / f'client{n}_console.txt'
            client_entry = [str(HERE / 'client.py')]
            if args.scenario == 'peer-churn' and n == 2:
                client_entry = ['-c', 'from verify_client import churn_worker; churn_worker()']
            command = [sys.executable, '-u', *client_entry, str(n), '--full-map',
                       '--log-dir', str(logs), '--output-dir', str(results)]
            if args.request_peer_id:
                command.append('--request-peer-id')
            proc = launch(command, client_log, processes)
            clients.append(proc)
            wait_ready(proc, client_log, f'joined as peer {n}')
        killed = monitor(clients, logs, results, args.scenario == 'peer-churn')
    finally:
        with (logs / 'netem_stats.txt').open('w', encoding='utf-8') as stream:
            subprocess.run(['tc', '-s', 'qdisc', 'show', 'dev', 'lo'], stdout=stream, check=False)
        for proc in reversed(processes):
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
    return verify_outputs(root, args.scenario, clients, killed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('scenario', choices=SCENARIOS)
    parser.add_argument('output', type=Path, help='new directory for this run')
    parser.add_argument('--server', type=Path, default=HERE / 'server.py')
    parser.add_argument('--request-peer-id', action='store_true')
    parser.add_argument('--test-fallback', action='store_true',
                        help='enable all-chunk serving in the legacy tracker for a churn test')
    args = parser.parse_args()
    args.server = args.server.resolve()
    if args.test_fallback and (args.scenario != 'peer-churn' or args.server != HERE / 'server.py'
                               or args.request_peer_id):
        parser.error('--test-fallback requires peer-churn with the bundled Phase 1 server')
    if (sys.platform != 'linux' or os.geteuid() != 0 or
            os.readlink('/proc/self/ns/net') == os.readlink('/proc/1/ns/net')):
        parser.error('run with sudo unshare --net python3 verify_client.py ... on Linux')
    root = args.output.resolve()
    root.mkdir(parents=True)
    passed = run(args, root)
    print(f'{args.scenario}: {"PASS" if passed else "FAIL"} ({root})')
    return 0 if passed else 1


if __name__ == '__main__':
    sys.exit(main())
