#!/usr/bin/env bash
# Install and control the TrainInfer console as a systemd service (Linux).
# Usage: scripts/service/traininfer-console.sh {install|uninstall|start|stop|restart|status|logs|health}
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SERVICE_NAME="${SERVICE_NAME:-traininfer-console}"
PORT="${PORT:-8081}"
UNIT_SRC="$ROOT/deploy/systemd/traininfer-console.service"
UNIT_DST="/etc/systemd/system/${SERVICE_NAME}.service"
ACTION="${1:-status}"

need_systemd() {
  command -v systemctl >/dev/null 2>&1 || { echo "systemctl not found" >&2; exit 1; }
}

case "$ACTION" in
  install)
    need_systemd
    [ "$(id -u)" -eq 0 ] || { echo "install requires root (use sudo)" >&2; exit 1; }
    sed -e "s#/opt/traininfer#$ROOT#g" -e "s#--port 8081#--port $PORT#" "$UNIT_SRC" > "$UNIT_DST"
    mkdir -p "$ROOT/logs" "$ROOT/tmp"
    systemctl daemon-reload
    systemctl enable --now "$SERVICE_NAME"
    echo "Installed $SERVICE_NAME -> http://127.0.0.1:$PORT"
    ;;
  uninstall)
    need_systemd
    [ "$(id -u)" -eq 0 ] || { echo "uninstall requires root (use sudo)" >&2; exit 1; }
    systemctl disable --now "$SERVICE_NAME" 2>/dev/null || true
    rm -f "$UNIT_DST"
    systemctl daemon-reload
    echo "Removed $SERVICE_NAME"
    ;;
  start|stop|restart)
    need_systemd
    systemctl "$ACTION" "$SERVICE_NAME"
    ;;
  status)
    need_systemd
    systemctl --no-pager status "$SERVICE_NAME" || true
    ;;
  health)
    curl -fsS --max-time 3 "http://127.0.0.1:$PORT/healthz" && echo
    ;;
  logs)
    need_systemd
    journalctl -u "$SERVICE_NAME" -n 80 --no-pager
    ;;
  *)
    echo "Usage: $0 {install|uninstall|start|stop|restart|status|logs|health}" >&2
    exit 2
    ;;
esac
