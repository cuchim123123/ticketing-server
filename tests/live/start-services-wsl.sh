#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
JAVA_BIN="${JAVA_BIN:-$(command -v java || echo /var/tmp/ticketing-foundation-tools/java/bin/java)}"
LOG_DIR="${TICKETING_LIVE_LOG_DIR:-/var/tmp/ticketing-live-logs}"
PID_FILE="${TICKETING_LIVE_PID_FILE:-/var/tmp/ticketing-live-pids.txt}"

EGRESS_TOKEN="${EGRESS_INTERNAL_AUTH_TOKEN:-local-egress-internal-token}"
GRPC_TOKEN="${GRPC_INTERNAL_AUTH_TOKEN:-local-grpc-internal-token}"
STRIPE_PORT="${STRIPE_SIM_PORT:-18099}"
GATEWAY_RATE_LIMIT="${GATEWAY_RATE_LIMIT_PER_MIN:-600}"
KAFKA_RELAY="${KAFKA_RELAY_ENABLED:-true}"

mkdir -p "$LOG_DIR"
chmod 700 "$LOG_DIR"
rm -f "$LOG_DIR"/*.log

# Clean any prior instances managed by this script
if [ -f "$PID_FILE" ]; then
  while read -r name pid; do
    [ -n "${pid:-}" ] && kill -9 "$pid" 2>/dev/null || true
  done < "$PID_FILE"
  rm -f "$PID_FILE"
fi

# Start local Stripe simulator from canonical tests/live/local-stripe-sim.py
STRIPE_SIM_HOST=127.0.0.1 STRIPE_SIM_PORT="$STRIPE_PORT" \
  python3 -u "$SCRIPT_DIR/local-stripe-sim.py" >"$LOG_DIR/local-stripe-sim.log" 2>&1 </dev/null &
echo "local-stripe-sim $!" >> "$PID_FILE"
echo "Started local-stripe-sim (PID=$!) on 127.0.0.1:$STRIPE_PORT"

start_svc() {
  local name="$1"
  shift
  local jar="$ROOT/services/$name/target/$name-0.1.0.jar"
  if [ ! -f "$jar" ]; then
    echo "Missing built JAR: $jar" >&2
    exit 1
  fi
  env OTEL_TRACES_EXPORT_ENABLED=false \
      SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE=12 \
      IDENTITY_DB_MAX_POOL=12 \
      CATALOG_DB_MAX_POOL=12 \
      CAMPAIGN_DB_MAX_POOL=12 \
      PAYMENT_DB_MAX_POOL=12 \
      ADMISSION_DB_MAX_POOL=12 \
      BOOKING_DB_MAX_POOL=12 \
      TICKETING_DB_MAX_POOL=12 \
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
      nohup "$JAVA_BIN" -Xms96m -Xmx384m -jar "$jar" >"$LOG_DIR/$name.log" 2>&1 </dev/null &
  local pid=$!
  echo "$name $pid" >> "$PID_FILE"
  echo "Started $name (PID=$pid)"
}

# Start identity-service first so JWKS is live
start_svc identity-service
for _ in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:${IDENTITY_MGMT_PORT:-9082}/actuator/health/readiness" 2>/dev/null | grep -q UP; then
    echo "READY: identity-service (:8082 / mgmt :9082 / gRPC :9182)"
    break
  fi
  sleep 1
done

start_svc payment-egress-gateway \
  EGRESS_INTERNAL_AUTH_TOKEN="$EGRESS_TOKEN" \
  TICKETING_EGRESS_ALLOW_INSECURE_LOCAL_FOR_TESTS=true \
  TICKETING_EGRESS_ALLOWED_HOSTS_0=api.stripe.com \
  TICKETING_EGRESS_ALLOWED_HOSTS_1=127.0.0.1 \
  TICKETING_EGRESS_PROVIDER_ALLOWED_HOSTS_STRIPE_0=api.stripe.com \
  TICKETING_EGRESS_PROVIDER_ALLOWED_HOSTS_STRIPE_1=127.0.0.1

start_svc inventory-reservation-service
start_svc event-catalog-service
start_svc sales-campaign-service
start_svc payment-integration-service \
  STRIPE_SECRET_KEY=sk_test_local_e2e_only \
  STRIPE_WEBHOOK_SECRET=whsec_local_e2e_only \
  STRIPE_API_BASE_URL="http://127.0.0.1:$STRIPE_PORT" \
  PAYMENT_EGRESS_URL="http://127.0.0.1:${EGRESS_PORT:-8090}" \
  PAYMENT_EGRESS_TOKEN="$EGRESS_TOKEN"
start_svc admission-service
start_svc booking-service
start_svc ticketing-service
start_svc read-projection-service
start_svc api-gateway \
  GATEWAY_RATE_LIMIT_PER_MIN="$GATEWAY_RATE_LIMIT"

SERVICES=(
  "identity-service:9082:9182"
  "payment-egress-gateway:9090:0"
  "inventory-reservation-service:9081:9181"
  "event-catalog-service:9083:9183"
  "sales-campaign-service:9084:9184"
  "payment-integration-service:9085:9185"
  "admission-service:9086:9186"
  "booking-service:9087:9187"
  "ticketing-service:9088:9188"
  "read-projection-service:9089:0"
  "api-gateway:9080:0"
)

DEADLINE=$((SECONDS + 150))
declare -A READY=()
while [ "$SECONDS" -lt "$DEADLINE" ]; do
  ALL_UP=1
  for entry in "${SERVICES[@]}"; do
    IFS=":" read -r name mgmt grpc <<< "$entry"
    if [ "${READY[$name]:-0}" = "1" ]; then continue; fi
    if curl -fsS "http://127.0.0.1:$mgmt/actuator/health/readiness" 2>/dev/null | grep -q UP; then
      if [ "$grpc" = "0" ] || (echo >/dev/tcp/127.0.0.1/"$grpc") 2>/dev/null; then
        READY[$name]=1
        echo "READY: $name (mgmt :$mgmt, gRPC :$grpc)"
        continue
      fi
    fi
    ALL_UP=0
  done
  if [ "$ALL_UP" = "1" ]; then
    echo "ALL_11_SERVICES_AND_8_GRPC_SERVERS_READY"
    exit 0
  fi
  sleep 2
done

echo "FAILED TO REACH READY STATE:" >&2
for entry in "${SERVICES[@]}"; do
  IFS=":" read -r name mgmt grpc <<< "$entry"
  if [ "${READY[$name]:-0}" != "1" ]; then
    echo "=== FAILED: $name ===" >&2
    tail -n 35 "$LOG_DIR/$name.log" || true
  fi
done
exit 1
