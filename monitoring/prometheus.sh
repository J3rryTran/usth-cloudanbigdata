#!/usr/bin/env bash
# Install and run Prometheus on the monitoring host (the laptop that hosts the worker VMs).
# No root needed: the binary lives in monitoring/bin and runs as a transient systemd --user unit.
#   bash monitoring/prometheus.sh install|start|stop|restart|status|logs
set -euo pipefail

VERSION=${PROM_VERSION:-3.16.0}
HERE=$(cd "$(dirname "$0")" && pwd)
BIN_DIR="$HERE/bin"
PROM_DIR="$BIN_DIR/prometheus-$VERSION.linux-amd64"
DATA_DIR=${PROM_DATA:-$HOME/usth-data/prometheus}
LISTEN=${PROM_LISTEN:-127.0.0.1:9090}
UNIT=usth-prometheus

install() {
  [[ -x $PROM_DIR/prometheus ]] && { echo "Prometheus $VERSION already installed"; return; }
  mkdir -p "$BIN_DIR"
  local base="https://github.com/prometheus/prometheus/releases/download/v$VERSION"
  local tgz="prometheus-$VERSION.linux-amd64.tar.gz"
  curl -fSL -o "$BIN_DIR/$tgz" "$base/$tgz"
  curl -fsSL "$base/sha256sums.txt" | grep " $tgz\$" | (cd "$BIN_DIR" && sha256sum -c -)
  tar -xzf "$BIN_DIR/$tgz" -C "$BIN_DIR" && rm "$BIN_DIR/$tgz"
}

start() {
  install
  mkdir -p "$DATA_DIR"
  "$PROM_DIR/promtool" check config "$HERE/prometheus.yml"
  systemd-run --user --unit="$UNIT" --collect \
    "$PROM_DIR/prometheus" \
    --config.file="$HERE/prometheus.yml" \
    --storage.tsdb.path="$DATA_DIR" \
    --storage.tsdb.retention.time=60d \
    --web.listen-address="$LISTEN" \
    --web.enable-lifecycle
  echo "Prometheus UI: http://$LISTEN  (data: $DATA_DIR)"
}

stop() { systemctl --user stop "$UNIT" 2>/dev/null || true; }

case ${1:-} in
  install) install ;;
  start) start ;;
  stop) stop ;;
  restart) stop; start ;;
  status) systemctl --user status "$UNIT" --no-pager -l | head -15 ;;
  logs) journalctl --user -u "$UNIT" -n 50 --no-pager ;;
  *) echo "usage: $0 install|start|stop|restart|status|logs" >&2; exit 1 ;;
esac
