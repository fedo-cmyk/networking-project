import csv, json, sys
from pathlib import Path
from statistics import median

root = Path(sys.argv[1] if len(sys.argv) > 1 else "evidence")
ACCEPT = {"baseline": "all 4 complete < 5000 ms, server <= 50 kbps",
          "moderate-loss": "map complete, duplicates <= 2%",
          "asymmetric-delay": "clients 3&4 serve > 75% of P2P chunks",
          "peer-churn": "survivors complete after Client 2 killed",
          "duplicate-reorder": "map complete, no corruption, duplicates discarded"}

def f(x):
    try: return float(x)
    except (TypeError, ValueError): return None

def peer_share(logs, serving=(3, 4)):
    tot = good = 0
    for n in range(1, 5):
        path = logs / f"client{n}_packets.csv"
        if not path.exists(): continue
        for row in csv.DictReader(path.open(encoding="utf-8")):
            if row["dir"] == "recv" and row["note"].startswith("accepted_chunk=") and row["peer_id"] not in ("", "0"):
                tot += 1; good += int(row["peer_id"]) in serving
    return good / tot if tot else None

per_run = []
for sdir in sorted(p for p in root.iterdir() if p.is_dir()):
    for rdir in sorted(sdir.glob("run*")):
        res, logs = rdir / "results", rdir / "logs"
        acc = res / "acceptance.json"
        if not acc.exists(): continue
        a = json.loads(acc.read_text())
        rows = list(csv.DictReader((res / "measurements.csv").open(encoding="utf-8"))) if (res / "measurements.csv").exists() else []
        comp = [f(r["completion_time_ms"]) for r in rows if f(r["completion_time_ms"]) is not None]
        chunks = sum(f(r["chunks_received"]) or 0 for r in rows)
        dups = sum(f(r["duplicate_chunk_count"]) or 0 for r in rows)
        ratios = [f(r["p2p_ratio"]) for r in rows if f(r["p2p_ratio"]) is not None]
        rtts = [f(r[k]) for r in rows for k in r if k.endswith("_mean_rtt_ms") and f(r[k]) is not None]
        payload = sum(f(r.get('chunk_payload_bytes')) or 0 for r in rows)
        beats = sum(f(r.get('bitmap_heartbeat_bytes_sent')) or 0 for r in rows)
        per_run.append(dict(
            scenario=sdir.name, run=rdir.name, passed=a["passed"],
            completion_time_ms_max=max(comp) if comp else None,
            p2p_transfer_ratio=sum(ratios) / len(ratios) if ratios else None,
            duplicate_chunk_count=dups, duplicate_pct=100 * dups / chunks if chunks else None,
            signaling_overhead_bytes=sum(f(r["signaling_overhead_bytes"]) or 0 for r in rows),
            mean_rtt_ms=sum(rtts) / len(rtts) if rtts else None,
            server_peak_kbps=a["server_peak_kbps"],
            server_peak_kbps_pcap=a.get("server_peak_kbps_pcap"),
            signaling_overhead_ratio=beats / payload if payload else None,
            unimpaired_peer_share=peer_share(logs) if sdir.name == "asymmetric-delay" else None))

if not per_run: sys.exit(f"no completed runs found under {root}")
fields = list(per_run[0])
with (root / "per_run.csv").open("w", newline="") as o:
    w = csv.DictWriter(o, fields); w.writeheader(); w.writerows(per_run)
metrics = fields[3:]
summary = []
for s in sorted({r["scenario"] for r in per_run}):
    rs = [r for r in per_run if r["scenario"] == s]
    row = dict(scenario=s, runs=len(rs), passed=sum(r["passed"] for r in rs), acceptance=ACCEPT.get(s, ""))
    for m in metrics:
        v = [r[m] for r in rs if r[m] is not None]
        row.update({f"{m}_min": min(v) if v else "", f"{m}_median": median(v) if v else "", f"{m}_max": max(v) if v else ""})
    summary.append(row)
with (root / "summary.csv").open("w", newline="") as o:
    w = csv.DictWriter(o, list(summary[0])); w.writeheader(); w.writerows(summary)
for r in summary: print(f"{r['scenario']:18} passed {r['passed']}/{r['runs']}")
def trio(r, m, d=0):
    v = [r.get(f'{m}_{k}') for k in ('min', 'median', 'max')]
    return ' / '.join('n/a' if x in ('', None) else f'{x:.{d}f}' for x in v)
with (root / 'rfc_results_table.txt').open('w', encoding='utf-8') as o:
    o.write('scenario | passed | completion ms | duplicates % | P2P ratio | server peak kbps (log) | server peak kbps (pcap) | signaling ratio\n')
    for r in summary:
        o.write(f"{r['scenario']} | {r['passed']}/{r['runs']} | {trio(r, 'completion_time_ms_max')} | "
                f"{trio(r, 'duplicate_pct', 2)} | {trio(r, 'p2p_transfer_ratio', 2)} | {trio(r, 'server_peak_kbps', 1)} | "
                f"{trio(r, 'server_peak_kbps_pcap', 1)} | {trio(r, 'signaling_overhead_ratio', 3)}\n")
try:
    import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
except ImportError:
    print("matplotlib missing - skipped plots"); sys.exit()
for m, label in (("completion_time_ms_max", "Completion time (ms, slowest client)"),
                 ("duplicate_chunk_count", "Duplicate chunks"), ("p2p_transfer_ratio", "P2P transfer ratio")):
    names = [r["scenario"] for r in summary]
    med = [r[f"{m}_median"] or 0 for r in summary]
    lo = [med[i] - (summary[i][f"{m}_min"] or 0) for i in range(len(summary))]
    hi = [(summary[i][f"{m}_max"] or 0) - med[i] for i in range(len(summary))]
    plt.figure(figsize=(7, 4)); plt.bar(names, med, yerr=[lo, hi], capsize=5)
    plt.ylabel(label); plt.title(f"{label} - median with min/max"); plt.xticks(rotation=15)
    plt.tight_layout(); plt.savefig(root / f"plot_{m}.png", dpi=150); plt.close()
