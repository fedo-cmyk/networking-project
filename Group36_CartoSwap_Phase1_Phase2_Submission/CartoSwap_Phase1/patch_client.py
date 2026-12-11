import sys
from pathlib import Path
path = Path("client.py")
raw = path.read_bytes().decode("utf-8")
crlf = "\r\n" in raw
src = raw.replace("\r\n", "\n")
if "def classify(" in src:
    print("already patched"); sys.exit(0)

def sub(old, new):
    global src
    assert src.count(old) == 1, "anchor not found exactly once: %r" % old[:70]
    src = src.replace(old, new)

sub("    complete: bool = False\n\n    def score",
    "    complete: bool = False\n    pid: int = 0\n    rtt_samples: int = 0\n\n    def score")
sub("    FALLBACK_GRACE = 4.0\n",
    "    FALLBACK_GRACE = 4.0\n    RTT_WAIT = 1.5          # wait for a first RTT sample before using a peer\n"
    "    SLOW_MARGIN_MS = 30.0   # a peer is slow if its RTT exceeds the best RTT by this much\n"
    "    DEFER_SECONDS = 3.0     # how long to leave slow-only chunks to the fast peers\n")
sub("        self.completion_announcements = 0\n\n    def transmit(",
    "        self.completion_announcements = 0\n        self.wanted = {}\n\n    def transmit(")
sub("self.peers[pid] = Peer(address, now)", "self.peers[pid] = Peer(address, now, pid=pid)")
sub("                peer.loss *= 0.8\n", "                peer.loss *= 0.8\n                peer.rtt_samples += 1\n")
sub("        candidates = [peer for peer in self.peers.values()\n"
    "                      if cid in peer.chunks and now - peer.last_seen < self.PEER_TIMEOUT]\n"
    "        if candidates:\n",
    "        candidates = [peer for peer in self.peers.values()\n"
    "                      if cid in peer.chunks and now - peer.last_seen < self.PEER_TIMEOUT\n"
    "                      and (peer.rtt_samples or now - self.started >= self.RTT_WAIT)]\n"
    "        if candidates:\n"
    "            fast_ids, slow_ids, me_fast = self.classify(now)\n"
    "            quick = [peer for peer in candidates if peer.pid not in slow_ids]\n"
    "            if quick:\n"
    "                candidates = quick\n"
    "            elif request is None and not self.take_slow(cid, now, fast_ids, me_fast):\n"
    "                return None\n")
sub("    def request_chunk(self, cid, address, now):\n",
    "    def classify(self, now):\n"
    "        live = {pid: peer for pid, peer in self.peers.items()\n"
    "                if peer.rtt_samples and now - peer.last_seen < self.PEER_TIMEOUT}\n"
    "        if not live:\n"
    "            return set(), set(), False\n"
    "        best = min(peer.rtt_ms for peer in live.values())\n"
    "        slow = {pid for pid, peer in live.items() if peer.rtt_ms > best + self.SLOW_MARGIN_MS}\n"
    "        return set(live) - slow, slow, best < self.SLOW_MARGIN_MS\n\n"
    "    def take_slow(self, cid, now, fast_ids, me_fast):\n"
    "        # A chunk held only by slow peers: fast clients split the work (cid modulo group size),\n"
    "        # everyone else waits for a fast peer to hold it, up to DEFER_SECONDS.\n"
    "        if now - self.wanted.setdefault(cid, now) >= self.DEFER_SECONDS:\n"
    "            return True\n"
    "        if not me_fast:\n"
    "            return False\n"
    "        group = sorted(fast_ids | {self.peer_id})\n"
    "        return cid % len(group) == group.index(self.peer_id)\n\n"
    "    def request_chunk(self, cid, address, now):\n")
if crlf:
    src = src.replace("\n", "\r\n")
path.write_bytes(src.encode("utf-8"))
print("client.py patched")
