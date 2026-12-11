#!/usr/bin/env bash
set -u
cd "$(dirname "$0")"
RUNS="${RUNS:-5}"
SCENARIOS="${SCENARIOS:-baseline moderate-loss asymmetric-delay peer-churn duplicate-reorder}"
SUDO=""; [ "$(id -u)" -ne 0 ] && SUDO="sudo"
for tool in tc tcpdump unshare python3; do
  command -v "$tool" >/dev/null || { echo "Missing '$tool'. Install: sudo apt install iproute2 tcpdump python3"; exit 1; }
done
mkdir -p evidence
{ echo "date: $(date -Is)"; echo "os: $(uname -a)"; python3 --version
  tc -V; tcpdump --version 2>&1 | head -1; echo "netem seed: 361"; } > evidence/environment.txt
fail=0
for s in $SCENARIOS; do
  for r in $(seq 1 "$RUNS"); do
    dir="evidence/$s/run$r"
    rm -rf "$dir"
    echo "=== $s run $r ==="
    $SUDO unshare --net python3 verify_client.py "$s" "$dir" --request-peer-id || fail=1
    if [ -f "$dir/pcaps/cartoswap.pcap" ]; then
      tcpdump -nn -tttt -r "$dir/pcaps/cartoswap.pcap" -c 80 > "$dir/pcap_excerpt.txt" 2>/dev/null
    fi
    if [ "$s" = "peer-churn" ]; then
      { cat "$dir/results/churn_event.json"; echo '--- survivor timeouts / re-routes:'
        grep -h 'timeout chunk' "$dir"/logs/client*_console.txt
        echo '--- server fallback sends for the dead peer chunks (first 20):'
        grep -h ',fallback' "$dir/logs/server_packets.csv" | head -20; } > "$dir/churn_excerpt.txt" 2>/dev/null
    fi
  done
done
{ for s in $SCENARIOS; do echo "## $s"; cat "evidence/$s/run1/netem_commands.txt" 2>/dev/null; done
  echo "## cleanup (namespace is discarded after each run; on a real interface use:)"
  echo "tc qdisc del dev <IF> root"; } > evidence/netem_commands_all.txt
python3 aggregate.py evidence
echo "Done. Evidence in ./evidence, summary in evidence/summary.csv"
exit $fail
