#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
SVC="$1"
MGMT_PORT="$2"
shift 2

PID_FILE="${TICKETING_LIVE_PID_FILE:-/var/tmp/ticketing-live-pids.txt}"
LOG_DIR="${TICKETING_LIVE_LOG_DIR:-/var/tmp/ticketing-live-logs}"
JAVA_BIN="${JAVA_BIN:-$(command -v java || echo /var/tmp/ticketing-foundation-tools/java/bin/java)}"
GRPC_TOKEN="${GRPC_INTERNAL_AUTH_TOKEN:-local-grpc-internal-token}"
KAFKA_RELAY="${KAFKA_RELAY_ENABLED:-true}"

if [ -f "$PID_FILE" ]; then
  OLD_PID=$(awk -v s="$SVC" '$1==s{print $2}' "$PID_FILE" || true)
  if [ -n "$OLD_PID" ]; then
    kill "$OLD_PID" 2>/dev/null || true
    sleep 2
  fi
  grep -v "^$SVC " "$PID_FILE" > "${PID_FILE}.tmp" || true
  mv "${PID_FILE}.tmp" "$PID_FILE"
fi

env OTEL_TRACES_EXPORT_ENABLED=false \
    SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE=12 \
    PAYMENT_DB_MAX_POOL=12 \
    AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-local}" \
    AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-local}" \
    AWS_REGION="${AWS_REGION:-ap-southeast-1}" \
    AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-ap-southeast-1}" \
    GRPC_INTERNAL_AUTH_TOKEN="$GRPC_TOKEN" \
    IDENTITY_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    CATALOG_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    CAMPAIGN_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    ADMISSION_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    BOOKING_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    PAYMENT_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    TICKETING_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    "$@" \
    nohup "$JAVA_BIN" -Xms96m -Xmx384m -jar "$ROOT/services/$SVC/target/$SVC-0.1.0.jar" >"$LOG_DIR/$SVC.log" 2>&1 </dev/null &
NEW_PID=$!
echo "$SVC $NEW_PID" >> "$PID_FILE"
for _ in $(seq 1 45); do
  if curl -fsS "http://127.0.0.1:$MGMT_PORT/actuator/health/readiness" 2>/dev/null | grep -q UP; then
    echo "READY: $SVC (PID=$NEW_PID)"
    exit 0
  fi
  sleep 1
done
tail -n 30 "$LOG_DIR/$SVC.log" >&2
exit 1
