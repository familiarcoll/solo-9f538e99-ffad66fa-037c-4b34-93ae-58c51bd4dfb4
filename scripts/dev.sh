#!/usr/bin/env bash
# Local runner used for development checks (Docker Compose is the deliverable).
#   ./scripts/dev.sh start|stop|status
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN="$ROOT/.run"
mkdir -p "$RUN"

start_one() {
  local name=$1 port=$2 app=$3
  shift 3
  env "$@" setsid nohup python3 -m uvicorn "$app" \
      --host 127.0.0.1 --port "$port" --no-access-log \
      > "$RUN/$name.log" 2>&1 &
  echo $! > "$RUN/$name.pid"
}

stop_one() {
  local name=$1
  if [[ -f "$RUN/$name.pid" ]]; then
    kill "$(cat "$RUN/$name.pid")" 2>/dev/null || true
    rm -f "$RUN/$name.pid"
  fi
}

case "${1:-start}" in
  start)
    stop_all() { :; }
    start_one primary 8001 replica.app:app REPLICA_NAME=primary DATA_ROOT="$ROOT/data/primary"
    start_one backup  8002 replica.app:app REPLICA_NAME=backup  DATA_ROOT="$ROOT/data/backup"
    start_one gateway 8000 gateway.app:app \
      PRIMARY_URL=http://127.0.0.1:8001 BACKUP_URL=http://127.0.0.1:8002
    sleep 2
    curl -fsS http://127.0.0.1:8000/healthz > /dev/null && echo "gateway up on :8000"
    ;;
  stop)
    for n in gateway backup primary; do stop_one "$n"; done
    echo stopped
    ;;
  status)
    for n in gateway backup primary; do
      if [[ -f "$RUN/$n.pid" ]] && kill -0 "$(cat "$RUN/$n.pid")" 2>/dev/null; then
        echo "$n: up ($(cat "$RUN/$n.pid"))"
      else
        echo "$n: down"
      fi
    done
    ;;
  *)
    echo "usage: $0 start|stop|status" >&2
    exit 2
    ;;
esac
