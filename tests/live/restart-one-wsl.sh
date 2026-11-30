#!/usr/bin/env bash
set -euo pipefail
SVC="$1"
MGMT_PORT="$2"
shift 2
PID_FILE="/var/tmp/ticketing-live-pids.txt"
LOG_DIR="/var/tmp/ticketing-live-logs"
JAVA_BIN="/var/tmp/ticketing-foundation-tools/java/bin/java"

OLD_PID=$(awk -v s="$SVC" '$1==s{print $2}' "$PID_FILE" || true)
if [ -n "$OLD_PID" ]; then
  kill "$OLD_PID" 2>/dev/null || true
  sleep 2
fi
grep -v "^$SVC " "$PID_FILE" > "${PID_FILE}.tmp" && mv "${PID_FILE}.tmp" "$PID_FILE"

env OTEL_TRACES_EXPORT_ENABLED=false \
    SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE=8 \
    PAYMENT_DB_MAX_POOL=8 \
    AWS_ACCESS_KEY_ID=test \
    AWS_SECRET_ACCESS_KEY=test \
    AWS_REGION=ap-southeast-1 \
    AWS_DEFAULT_REGION=ap-southeast-1 \
    "$@" \
    nohup "$JAVA_BIN" -Xms96m -Xmx320m -jar "services/$SVC/target/$SVC-0.1.0.jar" >"$LOG_DIR/$SVC.log" 2>&1 </dev/null &
NEW_PID=$!
echo "$SVC $NEW_PID" >> "$PID_FILE"
for i in $(seq 1 45); do
  if curl -fsS "http://127.0.0.1:$MGMT_PORT/actuator/health/readiness" 2>/dev/null | grep -q UP; then
    echo "READY: $SVC (PID=$NEW_PID)"
    exit 0
  fi
  sleep 1
done
tail -n 30 "$LOG_DIR/$SVC.log"
exit 1
