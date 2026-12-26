"""Launch a local CartoSwap transfer and visualize live packet logs."""

from collections import deque
import csv
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import tkinter as tk
from tkinter import messagebox

import protocol as p

LAN = 'Baseline LAN'
CHURN = 'Peer churn'
CHURN_PEER = 2
CHURN_EXIT = 23
NETEM = {'Moderate loss': 'moderate-loss', 'Asymmetric delay': 'asymmetric-delay',
         'Duplicate + reorder': 'duplicate-reorder'}
COMMANDS = dict(zip(('baseline', 'churn', 'loss', 'delay', 'reorder'), (LAN, CHURN, *NETEM)))


HERE = Path(__file__).resolve().parent
BG = '#0a101c'
PANEL = '#111d2d'
BORDER = '#24364c'
TEXT = '#eef4fb'
MUTED = '#9baec3'
SERVER = '#ffc878'
PEER = '#54e9c0'
KIT = ('#70a9ff', '#54e9c0', '#c49afb', '#ff9f9d')


class LocalRun:
    def __init__(self, scenario):
        self.scenario = scenario
        self.folder = Path(tempfile.mkdtemp(prefix='cartoswap-'))
        self.logs = self.folder / 'logs'
        self.results = self.folder / 'results'
        self.logs.mkdir()
        self.results.mkdir()
        self.processes = {}
        self.offsets = {}
        self.started = time.monotonic()
        self.chunks = {i: {} for i in range(1, p.NUM_CLIENTS + 1)}
        self.summaries = {}
        self.packets = 0
        self.retries = 0
        self.fallback = 0
        self.dropped_peer = None
        self.server_window = deque()
        self.server_window_bytes = 0
        self.server_peak_kbps = 0
        self.events = []
        self.flashes = {}
        self.port, *self.peer_ports = self.free_ports(p.NUM_CLIENTS + 1)
        self.launch(0, 'server.py', '--port', str(self.port))

    @staticmethod
    def free_ports(count):
        reserved = []
        try:
            for _ in range(count):
                sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                reserved.append(sock)
                sock.bind(('127.0.0.1', 0))
            return [sock.getsockname()[1] for sock in reserved]
        finally:
            for sock in reserved:
                sock.close()

    def launch(self, pid, script, *args):
        name = 'server' if pid == 0 else f'client{pid}'
        with (self.logs / f'{name}_console.txt').open('w', encoding='utf-8') as console:
            self.processes[pid] = subprocess.Popen(
                [sys.executable, '-u', str(HERE / script), *args, '--log-dir', str(self.logs)],
                cwd=HERE, stdout=console, stderr=subprocess.STDOUT,
                creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
            )

    def start_clients_if_ready(self):
        if len(self.processes) != 1:
            return
        console = (self.logs / 'server_console.txt').read_text(encoding='utf-8', errors='replace')
        if 'Server listening' not in console:
            if self.processes[0].poll() is not None:
                raise RuntimeError(console.strip() or 'Server exited during startup.')
            if time.monotonic() - self.started > 6:
                raise TimeoutError('Server did not start within six seconds.')
            return
        for i, port in enumerate(self.peer_ports, 1):
            churn = self.scenario == CHURN and i == CHURN_PEER
            script = 'gui.py' if churn else 'client.py'
            entry = ('--churn-client',) if churn else ()
            self.launch(i, script, *entry, str(i), '--full-map', '--request-peer-id',
                        '--server-port', str(self.port), '--listen-port', str(port),
                        '--linger', '2', '--output-dir', str(self.results))

    def tail_packets(self, pid):
        name = 'server' if pid == 0 else f'client{pid}'
        path = self.logs / f'{name}_packets.csv'
        if not path.exists():
            return
        with path.open('rb') as stream:
            stream.seek(self.offsets.get(pid, 0))
            data = stream.read()
            last_newline = data.rfind(b'\n') + 1
            self.offsets[pid] = stream.tell() - len(data) + last_newline
        for row in csv.reader(data[:last_newline].decode('utf-8').splitlines()):
            if len(row) == 11 and row[2] in ('send', 'recv'):
                self.on_packet(pid, row)

    def on_packet(self, pid, row):
        direction, kind, sender, flags, note = row[2], row[3], row[5], row[6], row[10]
        self.packets += direction == 'send'
        if pid == 0 and direction == 'send':
            elapsed = float(row[0])
            size = int(row[8]) + 28
            self.server_window.append((elapsed, size))
            self.server_window_bytes += size
            while elapsed - self.server_window[0][0] >= 1000:
                self.server_window_bytes -= self.server_window.popleft()[1]
            self.server_peak_kbps = max(self.server_peak_kbps, self.server_window_bytes * .008)
            if note == 'fallback':
                self.fallback += 1
                if self.fallback == 1:
                    self.event('Server served its first fallback chunk')
            if kind == 'PEER_LIST' and int(row[4]) == 1:
                self.event('Server sent its first PEER_LIST')
        if pid and direction == 'recv' and note.startswith('accepted_chunk='):
            cid = int(note.split('=', 1)[1])
            source = int(sender)
            self.chunks[pid][cid] = source
            self.flashes[(source, pid)] = time.monotonic()
            count = len(self.chunks[pid])
            if count in (64, 128, 192, p.NUM_CHUNKS):
                self.event(f'Peer {pid:02d} verified {count}/{p.NUM_CHUNKS} chunks')
        if pid and direction == 'send' and kind == 'CHUNK_REQ' and int(flags) & p.FLAG_RETX:
            self.retries += 1
            if self.retries == 1:
                self.event(f'Peer {pid:02d} retried {note.replace("=", " ")}')

    def event(self, content):
        self.events.insert(0, (time.monotonic() - self.started, content))
        del self.events[6:]

    def poll(self):
        self.start_clients_if_ready()
        for pid in self.processes:
            self.tail_packets(pid)
        target = self.processes.get(CHURN_PEER)
        if (self.scenario == CHURN and target is not None and target.poll() == CHURN_EXIT
                and len(self.chunks[CHURN_PEER]) == p.NUM_CHUNKS // 2
                and self.dropped_peer is None):
            self.dropped_peer = CHURN_PEER
            self.event('Peer 02 disconnected after verifying 128 chunks')
        done = all(i in self.processes and self.processes[i].poll() is not None for i in self.chunks)
        for i in self.chunks.keys() - self.summaries.keys():
            path = self.results / f'client{i}_summary.json'
            if path.exists():
                try:
                    self.summaries[i] = json.loads(path.read_text(encoding='utf-8'))
                except json.JSONDecodeError:
                    continue
        if self.processes[0].poll() is not None and not done:
            raise RuntimeError('The server exited while clients were active.')
        return done

    def stop(self):
        for process in reversed(list(self.processes.values())):
            if process.poll() is None:
                process.terminate()
        for process in self.processes.values():
            try:
                process.wait(timeout=0.3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


class DockerRun(LocalRun):
    def __init__(self, scenario):
        self.scenario, self.port, self.stage, self.passed = scenario, p.SERVER_PORT, 'build', False
        self.folder = Path(tempfile.mkdtemp(prefix='cartoswap-'))
        self.logs, self.results = self.folder / 'run' / 'logs', self.folder / 'run' / 'results'
        self.offsets, self.summaries, self.flashes, self.events = {}, {}, {}, []
        self.chunks = {i: {} for i in range(1, p.NUM_CLIENTS + 1)}
        self.packets = self.retries = self.fallback = 0
        self.server_window, self.dropped_peer = deque(), None
        self.server_window_bytes = self.server_peak_kbps = 0
        self.started = time.monotonic()
        (self.folder / 'Dockerfile').write_text(
            'FROM python:3.12-slim-bookworm\nRUN apt-get update && apt-get install -y iproute2 tcpdump\n')
        self.docker('build', '-t', 'cartoswap-netem', str(self.folder))

    def docker(self, *args):
        with (self.folder / f'docker_{self.stage}.txt').open('w') as console:
            self.process = subprocess.Popen(['docker', *args], stdout=console, stderr=subprocess.STDOUT)

    def poll(self):
        code = self.process.poll()
        if self.stage == 'build':
            if code:
                raise RuntimeError('Docker build failed. Is Docker Desktop running?')
            if code == 0:
                self.stage, self.started = 'run', time.monotonic()
                self.docker('run', '--rm', '--privileged', '--init', '--name', self.folder.name,
                            '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'PYTHONUNBUFFERED=1',
                            '-v', f'{HERE}:/work:ro', '-v', f'{self.folder}:/out', '-w', '/work',
                            'cartoswap-netem', 'unshare', '--net', 'python', 'verify_client.py',
                            NETEM[self.scenario], '/out/run', '--request-peer-id')
            return False
        for pid in range(p.NUM_CLIENTS + 1):
            self.tail_packets(pid)
        for i in self.chunks.keys() - self.summaries.keys():
            try:
                self.summaries[i] = json.loads((self.results / f'client{i}_summary.json').read_text())
            except (OSError, ValueError):
                pass
        if code is None:
            return False
        try:
            self.passed = json.loads((self.results / 'acceptance.json').read_text())['passed']
        except (OSError, ValueError):
            raise RuntimeError('Container stopped early, see docker_run.txt in Run files.')
        return True

    def stop(self):
        if self.process.poll() is None:
            if self.stage == 'run':
                subprocess.run(['docker', 'rm', '-f', self.folder.name], capture_output=True)
            self.process.kill()
            self.process.wait()


class Dashboard:
    def __init__(self, root):
        self.root = root
        self.run = None
        self.running = False
        self.status = 'READY'
        self.selected = 1
        self.peer_tabs = {}
        self.map_bounds = None
        self.selected_chunk = None
        root.title('CartoSwap | Network Lab')
        root.geometry('1220x800')
        root.minsize(980, 720)
        root.configure(bg=BG)
        root.protocol('WM_DELETE_WINDOW', self.close)

        header = tk.Frame(root, bg=BG, padx=30, pady=17)
        header.pack(fill='x')
        self.start_button = self.button(header, 'Start transfer', self.start, primary=True)
        self.start_button.pack(side='right', padx=(10, 0))
        self.stop_button = self.button(header, 'Stop', self.stop)
        self.stop_button.pack(side='right', padx=(10, 0))
        self.stop_button.configure(state='disabled')
        self.logs_button = self.button(header, 'Run files', self.open_files)
        self.logs_button.pack(side='right')
        self.logs_button.configure(state='disabled')
        self.scenario = tk.StringVar(value=LAN)
        self.selector = tk.OptionMenu(header, self.scenario, LAN, CHURN, *NETEM)
        self.selector.configure(bg=PANEL, fg=TEXT, activebackground=BORDER,
                                activeforeground=TEXT, highlightthickness=0, relief='flat',
                                font=('Segoe UI', 10, 'bold'), padx=9, pady=5)
        self.selector['menu'].configure(bg=PANEL, fg=TEXT, activebackground=BORDER,
                                       activeforeground=TEXT)
        self.selector.pack(side='right', padx=(10, 0))
        self.label(header, 'CARTOSWAP', 24, bold=True).pack(anchor='w')
        self.label(header, 'Network Lab   /   Select a scenario before starting', 11, MUTED).pack(anchor='w')

        self.board = tk.Canvas(root, bg=BG, highlightthickness=0)
        self.board.pack(fill='both', expand=True)
        self.board.bind('<Configure>', lambda _: self.draw())
        self.board.bind('<Button-1>', self.select_peer)
        self.board.bind('<Left>', lambda _: self.step_peer(-1))
        self.board.bind('<Right>', lambda _: self.step_peer(1))
        self.board.focus_set()
        self.tick()

    @staticmethod
    def label(parent, text, size, color=TEXT, bold=False):
        return tk.Label(parent, text=text, bg=BG, fg=color,
                        font=('Segoe UI', size, 'bold' if bold else 'normal'))

    @staticmethod
    def button(parent, title, command, primary=False):
        return tk.Button(parent, text=title, command=command, cursor='hand2', relief='flat',
                         bg=PEER if primary else PANEL, fg=BG if primary else TEXT,
                         activebackground='#92f5d9' if primary else BORDER,
                         activeforeground=BG if primary else TEXT, disabledforeground=MUTED,
                         font=('Segoe UI', 10, 'bold'), padx=15, pady=7, borderwidth=0)

    def start(self):
        if self.running:
            return
        try:
            self.run = (DockerRun if self.scenario.get() in NETEM else LocalRun)(self.scenario.get())
        except OSError as exc:
            messagebox.showerror('Could not start CartoSwap', str(exc))
            return
        self.selected_chunk = None
        self.run.event(f'{self.run.scenario} started on UDP {self.run.port}')
        self.running = True
        self.status = 'RUNNING'
        self.start_button.configure(state='disabled')
        self.selector.configure(state='disabled')
        self.logs_button.configure(state='normal')
        self.stop_button.configure(state='normal')
        self.draw()

    def finish(self, status, event):
        self.running = False
        self.status = status
        self.run.event(event)
        self.run.stop()
        self.stop_button.configure(state='disabled')
        self.start_button.configure(state='normal', text='Run again')
        self.selector.configure(state='normal')

    def stop(self):
        if self.running:
            self.finish('STOPPED', 'Transfer stopped by user')
            self.draw()

    def close(self):
        if self.running:
            self.run.stop()
        self.root.destroy()

    def open_files(self):
        try:
            folder = str(self.run.folder)
            if sys.platform == 'win32':
                os.startfile(folder)
            else:
                opener = 'open' if sys.platform == 'darwin' else 'xdg-open'
                subprocess.Popen([opener, folder])
        except OSError as exc:
            messagebox.showerror('Could not open run folder', str(exc))

    def tick(self):
        if self.running:
            try:
                done = self.run.poll()
                if done and self.run.scenario in NETEM:
                    self.finish('COMPLETE' if self.run.passed else 'INCOMPLETE', 'Acceptance checks done')
                elif done:
                    passed = [i for i, row in self.run.summaries.items()
                              if row.get('status') == 'ok' and row.get('full_map_complete')
                              and self.run.processes[i].returncode == 0]
                    expected = set(self.run.chunks)
                    churn = self.run.scenario == CHURN
                    if churn:
                        expected.discard(CHURN_PEER)
                    succeeded = set(passed) == expected and (
                        not churn or self.run.dropped_peer == CHURN_PEER)
                    if succeeded:
                        status = 'RECOVERED' if churn else 'COMPLETE'
                    else:
                        status = 'INCOMPLETE'
                    self.finish(status, f'{len(passed)}/{len(expected)} expected peers saved a verified map')
            except (OSError, RuntimeError) as exc:
                self.finish('FAILED', str(exc))
        self.draw()
        self.root.after(120, self.tick)

    def box(self, x, y, w, h, fill=PANEL, outline=BORDER):
        self.board.create_rectangle(x, y, x+w, y+h, fill=fill, outline=outline, width=1)

    def text(self, x, y, value, size=11, color=TEXT, bold=False, anchor='nw', font='Segoe UI'):
        self.board.create_text(x, y, text=value, anchor=anchor, fill=color,
                               font=(font, size, 'bold' if bold else 'normal'))

    def select_peer(self, event):
        self.board.focus_set()
        for pid, (x1, x2, y1, y2) in self.peer_tabs.items():
            if x1 <= event.x <= x2 and y1 <= event.y <= y2:
                self.selected = pid
                self.selected_chunk = None
                self.draw()
                return
        if self.map_bounds:
            x, y, cell, side = self.map_bounds
            if x <= event.x < x + side*cell and y <= event.y < y + side*cell:
                self.selected_chunk = int((event.y-y)//cell)*side + int((event.x-x)//cell)
                self.draw()

    def step_peer(self, step):
        self.selected = (self.selected - 1 + step) % p.NUM_CLIENTS + 1
        self.selected_chunk = None
        self.draw()

    def draw(self):
        self.board.delete('all')
        w, h = self.board.winfo_width(), self.board.winfo_height()
        if w < 100 or h < 100:
            return
        run = self.run
        chunks = run.chunks if run else {i: {} for i in range(1, 5)}
        now = time.monotonic()
        elapsed = (now - run.started if self.running else run.events[0][0]) if run else 0
        verified = sum(len(data) for data in chunks.values())
        relayed = sum(sum(src != p.SERVER_ID for src in data.values()) for data in chunks.values())

        gap, left = 16, 30
        card_width = (w - 2*left - 3*gap) / 4
        stats = [('SESSION', self.status, PEER if self.status in ('COMPLETE', 'RECOVERED', 'RUNNING') else SERVER),
                 ('VERIFIED CHUNKS', f'{verified:,} / {p.NUM_CHUNKS * p.NUM_CLIENTS:,}', TEXT),
                 ('P2P SHARE', f'{relayed / verified:.0%}' if verified else '—', PEER),
                 ('ELAPSED', f'{elapsed:.1f} s', TEXT)]
        for i, (label, value, color) in enumerate(stats):
            x = left + i*(card_width+gap)
            self.box(x, 4, card_width, 76)
            self.text(x+15, 15, label, 9, MUTED, True)
            self.text(x+15, 36, value, 20, color, True)

        middle, lower = 96, h - 151
        left_width = (w - 2*left - gap)*0.55
        right = left + left_width + gap
        right_width = w - left - right
        height = lower - middle - gap
        self.box(left, middle, left_width, height)
        self.box(right, middle, right_width, height)
        self.text(left+17, middle+13, 'Transfer topology', 15, bold=True)
        self.text(left+17, middle+43, 'Amber  server delivery     /     Mint  peer exchange', 9, MUTED)
        self.topology(left, middle+65, left_width, height-71, chunks, run, now)
        self.map_panel(right, middle, right_width, height, chunks)
        self.events_panel(left, lower, w-2*left, run)

    def topology(self, x, y, w, h, chunks, run, now):
        center = (x+w/2, y+h/2)
        positions = {0: center, 1: (x+w*.23, y+h*.24), 2: (x+w*.77, y+h*.24),
                     3: (x+w*.23, y+h*.76), 4: (x+w*.77, y+h*.76)}
        for a, b in ((1,2), (1,3), (2,4), (3,4), (1,4), (2,3), (0,1), (0,2), (0,3), (0,4)):
            self.board.create_line(*positions[a], *positions[b], fill=BORDER, dash=(3, 5))
        if run:
            for (source, target), started in run.flashes.items():
                age = now - started
                if age < .8 and source in positions:
                    sx, sy = positions[source]
                    tx, ty = positions[target]
                    progress = .22 + .66*age/.8
                    px, py = sx+(tx-sx)*progress, sy+(ty-sy)*progress
                    color = SERVER if source == 0 else PEER
                    self.board.create_line(sx, sy, tx, ty, fill=color, width=1, dash=(2, 6))
                    self.board.create_oval(px-4, py-4, px+4, py+4, fill=color, outline='')
        for pid, (nx, ny) in positions.items():
            dropped = run and pid == run.dropped_peer
            color = '#ff8995' if dropped else SERVER if pid == 0 else KIT[pid-1]
            self.board.create_oval(nx-24, ny-24, nx+24, ny+24, fill=BG, outline=color, width=2)
            self.text(nx, ny, 'S' if pid == 0 else f'{pid:02d}', 15, color, True, 'center', 'Consolas')
            if pid == 0:
                name = 'Seeder'
            else:
                name = f'{len(chunks[pid])} / {p.NUM_CHUNKS}'
            if dropped:
                name = 'Disconnected'
            self.text(nx, ny+29, name, 10, color, True, 'n')

    def map_panel(self, x, y, w, h, chunks):
        data = chunks[self.selected]
        self.text(x+17, y+13, 'Chunk map', 15, bold=True)
        self.text(x+17, y+42, 'Choose a peer, then click a chunk', 9, MUTED)
        self.peer_tabs = {}
        for pid in chunks:
            px, py = x+17+(pid-1)*52, y+63
            active = pid == self.selected
            color = KIT[pid-1]
            self.box(px, py, 44, 24, color if active else BG, color if active else BORDER)
            self.text(px+22, py+12, f'P{pid:02d}', 9, BG if active else TEXT, True, 'center')
            self.peer_tabs[pid] = (px, px+44, py, py+24)
        side = math.isqrt(p.NUM_CHUNKS)
        cell = min((w-34)/side, (h-184)/side)
        origin = x+(w-side*cell)/2
        self.map_bounds = (origin, y+96, cell, side)
        for cid in range(p.NUM_CHUNKS):
            cx, cy = origin+(cid%side)*cell, y+96+(cid//side)*cell
            source = data.get(cid)
            color = BORDER if source is None else SERVER if source == 0 else PEER
            self.box(cx, cy, cell-2, cell-2, color, TEXT if cid == self.selected_chunk else color)
        self.peer_details(x, y+h-79, w, data)

    def peer_details(self, x, y, w, data):
        self.board.create_line(x+17, y, x+w-17, y, fill=BORDER)
        if self.selected_chunk is None:
            seed = sum(source == p.SERVER_ID for source in data.values())
            source_line = f'{seed} from server   /   {len(data)-seed} from peers'
        else:
            source = data.get(self.selected_chunk)
            origin = 'Waiting for data' if source is None else 'Server' if source == 0 else f'Peer {source:02d}'
            source_line = f'Chunk {self.selected_chunk:03d}   /   {origin}'
        self.text(x+17, y+8, source_line, 10, TEXT, True)
        summary = self.run.summaries.get(self.selected) if self.run else None
        if summary and summary.get('completion_time_ms') is not None:
            seconds = summary['completion_time_ms'] / 1000
            duplicates = summary['duplicate_chunk_count']
            signaling = summary['signaling_overhead_bytes']
            self.text(x+17, y+31, f'{seconds:.2f} s   /   {duplicates} duplicates   /   {signaling:,} B signaling',
                      9, PEER)
            rtts = summary['mean_rtt_ms_per_peer']
            values = '    '.join(f'P{int(pid):02d}  {rtt:.1f} ms' if rtt is not None
                                 else f'P{int(pid):02d}  —' for pid, rtt in sorted(rtts.items()))
            self.text(x+17, y+51, f'Mean RTT    {values}', 9, MUTED)
        else:
            self.text(x+17, y+31, f'{len(data)} / {p.NUM_CHUNKS} verified', 9, MUTED)
            self.text(x+17, y+51, 'Timing, duplicates and RTT appear after completion', 9, MUTED)

    def events_panel(self, x, y, w, run):
        self.box(x, y, w, 132)
        self.text(x+17, y+12, 'Transfer activity', 14, bold=True)
        if run:
            detail = (f'{run.retries} retries   /   {run.fallback} fallback packets   /   '
                      f'{run.server_peak_kbps:.1f} kbps peak server')
            self.text(x+w-17, y+15, detail, 10, MUTED, anchor='ne')
        events = run.events[:4] if run else [(0, 'Start a local transfer to watch the peers assemble the map.')]
        for index, (elapsed, event) in enumerate(events):
            line = y+40+index*20
            self.text(x+17, line, f'{elapsed:05.1f}s', 9, PEER, font='Consolas')
            self.text(x+85, line, event[:120], 10)


def main():
    root = tk.Tk()
    dashboard = Dashboard(root)
    if len(sys.argv) > 1:
        dashboard.scenario.set(COMMANDS[sys.argv[1]])
        root.after(500, dashboard.start)
    root.mainloop()


def churn_client(argv):
    from client import FullMapClient, main as client_main

    receive = FullMapClient.receive

    def receive_until_disconnect(client):
        receive(client)
        if len(client.have) == p.NUM_CHUNKS // 2:
            os._exit(CHURN_EXIT)

    FullMapClient.receive = receive_until_disconnect
    return client_main(argv)


if __name__ == '__main__':
    if sys.argv[1:2] == ['--churn-client']:
        sys.exit(churn_client(sys.argv[2:]))
    main()
