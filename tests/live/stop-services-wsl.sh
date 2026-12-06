#!/usr/bin/env bash
set -euo pipefail
PID_FILE="${TICKETING_LIVE_PID_FILE:-/var/tmp/ticketing-live-pids.txt}"
if [ -f "$PID_FILE" ]; then
  while read -r name pid; do
    [ -n "${pid:-}" ] && kill "$pid" 2>/dev/null || true
    echo "Stopped $name (PID=${pid:-})"
  done < "$PID_FILE"
  rm -f "$PID_FILE"
fi
