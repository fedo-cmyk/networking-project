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
SCENARIOS = ('baseline', 'moderate-loss', 'asymmetric-delay', 'peer-churn')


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


def setup_network(scenario, root):
    commands = [['ip', 'link', 'set', 'lo', 'up']]
    loss_setup = ['tc', 'qdisc', 'replace', 'dev', 'lo', 'root']
    if scenario == 'moderate-loss':
        commands.append(loss_setup + ['netem', 'loss', '5%'])
    if scenario == 'asymmetric-delay':
        commands.extend([
            loss_setup + ['handle', '1:', 'prio', 'bands', '3', 'priomap'] + ['0'] * 16,
            ['tc', 'qdisc', 'replace', 'dev', 'lo', 'parent', '1:3', 'handle', '30:',
             'netem', 'delay', '100ms', '20ms'],
        ])
        for port in (5001, 5002):
            commands.append(['tc', 'filter', 'add', 'dev', 'lo', 'protocol', 'ip',
                             'parent', '1:', 'prio', '1', 'u32', 'match', 'ip', 'protocol',
                             '17', '0xff', 'match', 'ip', 'sport', str(port), '0xffff',
                             'flowid', '1:3'])
    with (root / 'netem_commands.txt').open('w', encoding='utf-8') as log:
        for command in commands:
            print(shlex.join(command), file=log, flush=True)
            subprocess.run(command, check=True, stdout=log, stderr=subprocess.STDOUT)


def launch(command, console, processes):
    with console.open('w', encoding='utf-8') as stream:
        proc = subprocess.Popen(command, cwd=HERE, stdout=stream, stderr=subprocess.STDOUT)
    processes.append(proc)
    return proc


def wait_ready(proc, console, marker):
    deadline = time.monotonic() + 6
    while proc.poll() is None and time.monotonic() < deadline:
        if marker in console.read_text(encoding='utf-8'):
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
    if rows:
        with (results / 'measurements.csv').open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    (results / 'acceptance.json').write_text(
        json.dumps(dict(scenario=scenario, passed=ok, churn_killed=killed,
                        server_peak_kbps=stats['peak_kbps'],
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
