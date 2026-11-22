#!/usr/bin/env bash
# Keep experiment data on the worker DataNodes.
#
# node332 is reachable only through a Tailscale DERP relay (~100 ms, ~2.5 MB/s), so
# any HDFS block written to or read from its DataNode runs at relay speed and
# dominates the measurement. Rejecting worker -> node332:9866 connections makes
# HDFS clients and DataNode pipelines exclude that DataNode immediately and pick
# the other worker instead (icmp-port-unreachable fails connect() at once; tcp-reset in OUTPUT
# leaves it pending until the 65 s DataNode connect timeout). The NameNode (9000) and Spark master (7077) stay reachable.
#
# Run on each worker:  bash hdfs/worker-isolate-master-datanode.sh on|off|status
# The rule is not persistent; re-apply after a VM reboot.
set -euo pipefail
MASTER=${MASTER_TS_IP:-100.116.4.96}
RULE=(OUTPUT -d "$MASTER" -p tcp --dport 9866 -j REJECT --reject-with icmp-port-unreachable -m comment --comment usth-isolate-master-dn)

case ${1:-status} in
  on) sudo iptables -C "${RULE[@]}" 2>/dev/null || sudo iptables -I "${RULE[@]}" ;;
  off) while sudo iptables -C "${RULE[@]}" 2>/dev/null; do sudo iptables -D "${RULE[@]}"; done ;;
  status) ;;
  *) echo "usage: $0 on|off|status" >&2; exit 1 ;;
esac
sudo iptables -S OUTPUT | grep usth-isolate-master-dn || echo "isolation off"
