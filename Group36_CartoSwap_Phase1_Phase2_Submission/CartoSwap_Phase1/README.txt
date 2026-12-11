

=====================  PHASE 2  =====================
New in Phase 2: full-map client (client.py --full-map), metrics.py, verify_client.py,
test_client.py, run_experiments.sh, aggregate.py, evidence/, docs/Group36_MiniRFC_Sections4-7.

Run all scenarios (Linux, WSL2, or a privileged Docker container on a native filesystem):
  sudo apt install iproute2 tcpdump python3 python3-matplotlib
  bash run_experiments.sh                       4 scenarios x 5 runs, then aggregate
  RUNS=1 SCENARIOS=baseline bash run_experiments.sh      quick test
  python3 -m unittest -v test_client            unit tests

Single scenario (inside a new network namespace so netem never touches the host):
  sudo unshare --net python3 verify_client.py <baseline|moderate-loss|asymmetric-delay|peer-churn> <outdir> --request-peer-id

Evidence: evidence/<scenario>/runN/{pcaps,logs,results}, netem_commands.txt, pcap_excerpt.txt;
evidence/netem_commands_all.txt, per_run.csv, summary.csv (min/median/max), plot_*.png.
netem commands (also in evidence/netem_commands_all.txt):
## baseline
ip link set lo up
## moderate-loss
ip link set lo up
tc qdisc replace dev lo root netem loss 5%
## asymmetric-delay
ip link set lo up
tc qdisc replace dev lo root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
tc qdisc replace dev lo parent 1:3 handle 30: netem delay 100ms 20ms
tc filter add dev lo protocol ip parent 1: prio 1 u32 match ip protocol 17 0xff match ip sport 5001 0xffff flowid 1:3
tc filter add dev lo protocol ip parent 1: prio 1 u32 match ip protocol 17 0xff match ip sport 5002 0xffff flowid 1:3
## peer-churn
ip link set lo up
## cleanup (namespace is discarded after each run; on a real interface use:)
tc qdisc del dev <IF> root

Remove netem on a real interface:  sudo tc qdisc del dev <IF> root
Note: the server paces all output to 6,000 B/s and serves any requested chunk (slice = seeding assignment only).
