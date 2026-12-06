#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
SVC="$1"
MGMT_PORT="$2"
shift 2

PID_FILE="${TICKETING_LIVE_PID_FILE:-/var/tmp/ticketing-live-pids.txt}"
LOG_DIR="${TICKETING_LIVE_LOG_DIR:-/var/tmp/ticketing-live-logs}"
JAR_STAGE_DIR="${TICKETING_LIVE_JAR_DIR:-/var/tmp/ticketing-live-jars}"
KEY_DIR="$LOG_DIR/keys"
JAVA_BIN="${JAVA_BIN:-$(command -v java || echo /var/tmp/ticketing-foundation-tools/java/bin/java)}"
GRPC_TOKEN="${GRPC_INTERNAL_AUTH_TOKEN:-local-grpc-internal-token}"
KAFKA_RELAY="${KAFKA_RELAY_ENABLED:-true}"
BIND_ADDR="${LIVE_BIND_ADDRESS:-127.0.0.1}"
PG_PORT="${POSTGRES_PORT:-5432}"
KAFKA_EXT_PORT="${KAFKA_PORT:-19092}"
MONGO_EXT_PORT="${MONGO_PORT:-27017}"

if [ -f "$PID_FILE" ]; then
  OLD_PID=$(awk -v s="$SVC" '$1==s{print $2}' "$PID_FILE" || true)
  if [ -n "$OLD_PID" ]; then
    kill "$OLD_PID" 2>/dev/null || true
    sleep 2
  fi
  grep -v "^$SVC " "$PID_FILE" > "${PID_FILE}.tmp" || true
  mv "${PID_FILE}.tmp" "$PID_FILE"
fi

EXTRA_ENV=()
case "$SVC" in
  booking-service)
    EXTRA_ENV+=(BOOKING_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/booking_db")
    ;;
  ticketing-service)
    EXTRA_ENV+=(TICKETING_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/ticketing_db")
    [ -f "$KEY_DIR/ticketing-ec.pem" ] && EXTRA_ENV+=(TICKETING_QR_PRIVATE_KEY_PEM="$(cat "$KEY_DIR/ticketing-ec.pem")")
    [ -f "$KEY_DIR/ticketing-ec.pub.pem" ] && EXTRA_ENV+=(TICKETING_QR_PUBLIC_KEY_PEM="$(cat "$KEY_DIR/ticketing-ec.pub.pem")")
    ;;
  admission-service)
    EXTRA_ENV+=(ADMISSION_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/admission_db")
    [ -f "$KEY_DIR/admission-ec.pem" ] && EXTRA_ENV+=(ADMISSION_SIGNING_PRIVATE_KEY_PEM="$(cat "$KEY_DIR/admission-ec.pem")")
    [ -f "$KEY_DIR/admission-ec.pub.pem" ] && EXTRA_ENV+=(ADMISSION_SIGNING_PUBLIC_KEY_PEM="$(cat "$KEY_DIR/admission-ec.pub.pem")")
    ;;
  read-projection-service)
    EXTRA_ENV+=(PROJECTION_MONGO_URI="mongodb://127.0.0.1:$MONGO_EXT_PORT/ticketing_projection?directConnection=true")
    ;;
esac

JAR_PATH="$ROOT/services/$SVC/target/$SVC-0.1.0.jar"
case "$ROOT" in
  /mnt/*)
    mkdir -p "$JAR_STAGE_DIR"
    if [ ! -f "$JAR_STAGE_DIR/$SVC-0.1.0.jar" ] || [ "$JAR_PATH" -nt "$JAR_STAGE_DIR/$SVC-0.1.0.jar" ]; then
      cp -f "$JAR_PATH" "$JAR_STAGE_DIR/$SVC-0.1.0.jar"
    fi
    JAR_PATH="$JAR_STAGE_DIR/$SVC-0.1.0.jar"
    ;;
esac

env OTEL_TRACES_EXPORT_ENABLED=false \
    SERVER_ADDRESS="$BIND_ADDR" \
    MANAGEMENT_ADDRESS="$BIND_ADDR" \
    SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE=12 \
    PAYMENT_DB_MAX_POOL=12 \
    KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:$KAFKA_EXT_PORT" \
    AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-local}" \
    AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-local}" \
    AWS_REGION="${AWS_REGION:-ap-southeast-1}" \
    AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-ap-southeast-1}" \
    AWS_SQS_ENDPOINT="http://127.0.0.1:${LOCALSTACK_PORT:-4566}" \
    AWS_DYNAMODB_ENDPOINT="http://127.0.0.1:${DYNAMODB_PORT:-8000}" \
    AWS_S3_ENDPOINT="http://127.0.0.1:${LOCALSTACK_PORT:-4566}" \
    GRPC_INTERNAL_AUTH_TOKEN="$GRPC_TOKEN" \
    IDENTITY_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    CATALOG_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    CAMPAIGN_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    ADMISSION_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    BOOKING_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    PAYMENT_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    TICKETING_KAFKA_RELAY_ENABLED="$KAFKA_RELAY" \
    "${EXTRA_ENV[@]}" \
    "$@" \
    nohup "$JAVA_BIN" -Xms"${LIVE_JVM_XMS:-64m}" -Xmx"${LIVE_JVM_XMX:-224m}" -jar "$JAR_PATH" >"$LOG_DIR/$SVC.log" 2>&1 </dev/null &
NEW_PID=$!
echo "$SVC $NEW_PID" >> "$PID_FILE"
for _ in $(seq 1 45); do
  if curl -fsS --max-time 2 "http://127.0.0.1:$MGMT_PORT/actuator/health/readiness" 2>/dev/null | grep -q UP; then
    echo "READY: $SVC (PID=$NEW_PID)"
    exit 0
  fi
  sleep 1
done
tail -n 30 "$LOG_DIR/$SVC.log" >&2
exit 1
