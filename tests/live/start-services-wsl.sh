#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
JAVA_BIN="${JAVA_BIN:-$(command -v java || echo /var/tmp/ticketing-foundation-tools/java/bin/java)}"
LOG_DIR="${TICKETING_LIVE_LOG_DIR:-/var/tmp/ticketing-live-logs}"
PID_FILE="${TICKETING_LIVE_PID_FILE:-/var/tmp/ticketing-live-pids.txt}"
JAR_STAGE_DIR="${TICKETING_LIVE_JAR_DIR:-/var/tmp/ticketing-live-jars}"
KEY_DIR="$LOG_DIR/keys"

EGRESS_TOKEN="${EGRESS_INTERNAL_AUTH_TOKEN:-local-egress-internal-token}"
GRPC_TOKEN="${GRPC_INTERNAL_AUTH_TOKEN:-local-grpc-internal-token}"
STRIPE_PORT="${STRIPE_SIM_PORT:-18099}"
GATEWAY_RATE_LIMIT="${GATEWAY_RATE_LIMIT_PER_MIN:-600}"
KAFKA_RELAY="${KAFKA_RELAY_ENABLED:-true}"
BIND_ADDR="${LIVE_BIND_ADDRESS:-127.0.0.1}"

PG_PORT="${POSTGRES_PORT:-5432}"
KAFKA_EXT_PORT="${KAFKA_PORT:-19092}"
MONGO_EXT_PORT="${MONGO_PORT:-27017}"
GW_PORT="${GATEWAY_PORT:-8080}"
GW_MGMT="${GATEWAY_MGMT_PORT:-9080}"
INV_PORT="${INVENTORY_PORT:-8081}"
INV_MGMT="${INVENTORY_MGMT_PORT:-9081}"
CAT_PORT="${CATALOG_PORT:-8083}"
CAT_MGMT="${CATALOG_MGMT_PORT:-9083}"

mkdir -p "$LOG_DIR" "$KEY_DIR" "$JAR_STAGE_DIR"
chmod 700 "$LOG_DIR" "$KEY_DIR" "$JAR_STAGE_DIR"
rm -f "$LOG_DIR"/*.log

# Clean any prior instances managed by this script
if [ -f "$PID_FILE" ]; then
  while read -r name pid; do
    [ -n "${pid:-}" ] && kill -9 "$pid" 2>/dev/null || true
  done < "$PID_FILE"
  rm -f "$PID_FILE"
fi

# Generate disposable local persistent RS256 (identity) and ES256 (admission, ticketing) PEM keys (0600)
if [ ! -f "$KEY_DIR/identity-rsa.pem" ]; then
  openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$KEY_DIR/identity-rsa.pem" >/dev/null 2>&1
  chmod 600 "$KEY_DIR/identity-rsa.pem"
fi
if [ ! -f "$KEY_DIR/admission-ec.pem" ]; then
  openssl ecparam -name prime256v1 -genkey -noout 2>/dev/null | openssl pkcs8 -topk8 -nocrypt -out "$KEY_DIR/admission-ec.pem"
  openssl pkey -in "$KEY_DIR/admission-ec.pem" -pubout -out "$KEY_DIR/admission-ec.pub.pem" >/dev/null 2>&1
  chmod 600 "$KEY_DIR/admission-ec.pem" "$KEY_DIR/admission-ec.pub.pem"
fi
if [ ! -f "$KEY_DIR/ticketing-ec.pem" ]; then
  openssl ecparam -name prime256v1 -genkey -noout 2>/dev/null | openssl pkcs8 -topk8 -nocrypt -out "$KEY_DIR/ticketing-ec.pem"
  openssl pkey -in "$KEY_DIR/ticketing-ec.pem" -pubout -out "$KEY_DIR/ticketing-ec.pub.pem" >/dev/null 2>&1
  chmod 600 "$KEY_DIR/ticketing-ec.pem" "$KEY_DIR/ticketing-ec.pub.pem"
fi

JWT_PRIV_PEM="$(cat "$KEY_DIR/identity-rsa.pem")"
ADM_PRIV_PEM="$(cat "$KEY_DIR/admission-ec.pem")"
ADM_PUB_PEM="$(cat "$KEY_DIR/admission-ec.pub.pem")"
TKT_PRIV_PEM="$(cat "$KEY_DIR/ticketing-ec.pem")"
TKT_PUB_PEM="$(cat "$KEY_DIR/ticketing-ec.pub.pem")"

# Start local Stripe simulator from canonical tests/live/local-stripe-sim.py
STRIPE_SIM_HOST="$BIND_ADDR" STRIPE_SIM_PORT="$STRIPE_PORT" \
  nohup python3 -u "$SCRIPT_DIR/local-stripe-sim.py" >"$LOG_DIR/local-stripe-sim.log" 2>&1 </dev/null &
echo "local-stripe-sim $!" >> "$PID_FILE"
echo "Started local-stripe-sim (PID=$!) on $BIND_ADDR:$STRIPE_PORT"

start_svc() {
  local name="$1"
  shift
  local src_jar="$ROOT/services/$name/target/$name-0.1.0.jar"
  if [ ! -f "$src_jar" ]; then
    echo "Missing built JAR: $src_jar" >&2
    exit 1
  fi
  local jar="$src_jar"
  case "$ROOT" in
    /mnt/*)
      jar="$JAR_STAGE_DIR/$name-0.1.0.jar"
      if [ ! -f "$jar" ] || [ "$src_jar" -nt "$jar" ]; then
        cp -f "$src_jar" "$jar"
      fi
      ;;
  esac
  env OTEL_TRACES_EXPORT_ENABLED=false \
      SERVER_ADDRESS="$BIND_ADDR" \
      MANAGEMENT_ADDRESS="$BIND_ADDR" \
      SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE=12 \
      IDENTITY_DB_MAX_POOL=12 \
      CATALOG_DB_MAX_POOL=12 \
      CAMPAIGN_DB_MAX_POOL=12 \
      PAYMENT_DB_MAX_POOL=12 \
      ADMISSION_DB_MAX_POOL=12 \
      BOOKING_DB_MAX_POOL=12 \
      TICKETING_DB_MAX_POOL=12 \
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
      "$@" \
      nohup "$JAVA_BIN" -Xms"${LIVE_JVM_XMS:-64m}" -Xmx"${LIVE_JVM_XMX:-224m}" -jar "$jar" >"$LOG_DIR/$name.log" 2>&1 </dev/null &
  local pid=$!
  echo "$name $pid" >> "$PID_FILE"
  echo "Started $name (PID=$pid)"
}

# Start identity-service first so JWKS is live
start_svc identity-service \
  IDENTITY_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/identity_db" \
  JWT_PRIVATE_KEY_PEM="$JWT_PRIV_PEM"

for _ in $(seq 1 60); do
  if curl -fsS --max-time 2 "http://127.0.0.1:9082/actuator/health/readiness" 2>/dev/null | grep -q UP; then
    echo "READY: identity-service (:8082 / mgmt :9082 / gRPC :9182)"
    break
  fi
  sleep 1
done

wait_wave() {
  local deadline=$((SECONDS + 90))
  local -A wready=()
  while [ "$SECONDS" -lt "$deadline" ]; do
    local ok=1
    for entry in "$@"; do
      IFS=":" read -r name mgmt grpc <<< "$entry"
      if [ "${wready[$name]:-0}" = "1" ]; then continue; fi
      if curl -fsS --max-time 2 "http://127.0.0.1:$mgmt/actuator/health/readiness" 2>/dev/null | grep -q UP; then
        if [ "$grpc" = "0" ] || (timeout 1 bash -c "echo >/dev/tcp/127.0.0.1/$grpc") 2>/dev/null; then
          wready[$name]=1
          echo "READY: $name (mgmt :$mgmt, gRPC :$grpc)"
          continue
        fi
      fi
      ok=0
    done
    if [ "$ok" = "1" ]; then return 0; fi
    sleep 2
  done
  echo "FAILED TO REACH READY STATE:" >&2
  for entry in "$@"; do
    IFS=":" read -r name mgmt grpc <<< "$entry"
    if [ "${wready[$name]:-0}" != "1" ]; then
      echo "=== FAILED: $name ===" >&2
      tail -n 35 "$LOG_DIR/$name.log" || true
    fi
  done
  exit 1
}

# Wave 1: core authority + catalog + campaign + egress (5 JVMs)
start_svc payment-egress-gateway \
  EGRESS_INTERNAL_AUTH_TOKEN="$EGRESS_TOKEN" \
  TICKETING_EGRESS_ALLOW_INSECURE_LOCAL_FOR_TESTS=true \
  TICKETING_EGRESS_ALLOWED_HOSTS_0=api.stripe.com \
  TICKETING_EGRESS_ALLOWED_HOSTS_1=127.0.0.1 \
  TICKETING_EGRESS_PROVIDER_ALLOWED_HOSTS_STRIPE_0=api.stripe.com \
  TICKETING_EGRESS_PROVIDER_ALLOWED_HOSTS_STRIPE_1=127.0.0.1

start_svc inventory-reservation-service \
  SERVER_PORT="$INV_PORT" \
  MANAGEMENT_PORT="$INV_MGMT" \
  INVENTORY_ADVERTISED_URL="http://127.0.0.1:$INV_PORT" \
  INVENTORY_REDIS_HOST_OVERRIDE=127.0.0.1

start_svc event-catalog-service \
  SERVER_PORT="$CAT_PORT" \
  MANAGEMENT_PORT="$CAT_MGMT" \
  CATALOG_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/catalog_db"

start_svc sales-campaign-service \
  CAMPAIGN_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/campaign_db"

start_svc admission-service \
  ADMISSION_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/admission_db" \
  ADMISSION_SIGNING_PRIVATE_KEY_PEM="$ADM_PRIV_PEM" \
  ADMISSION_SIGNING_PUBLIC_KEY_PEM="$ADM_PUB_PEM"

wait_wave \
  "payment-egress-gateway:9090:0" \
  "inventory-reservation-service:$INV_MGMT:9181" \
  "event-catalog-service:$CAT_MGMT:9183" \
  "sales-campaign-service:9084:9184" \
  "admission-service:9086:9186"

# Wave 2: booking + payment + ticketing + projection + gateway (5 JVMs)
start_svc payment-integration-service \
  PAYMENT_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/payment_db" \
  STRIPE_SECRET_KEY=sk_test_local_e2e_only \
  STRIPE_WEBHOOK_SECRET=whsec_local_e2e_only \
  STRIPE_API_BASE_URL="http://127.0.0.1:$STRIPE_PORT" \
  PAYMENT_EGRESS_URL="http://127.0.0.1:${EGRESS_PORT:-8090}" \
  PAYMENT_EGRESS_TOKEN="$EGRESS_TOKEN"

start_svc booking-service \
  BOOKING_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/booking_db"

start_svc ticketing-service \
  TICKETING_DB_URL="jdbc:postgresql://127.0.0.1:$PG_PORT/ticketing_db" \
  TICKETING_QR_PRIVATE_KEY_PEM="$TKT_PRIV_PEM" \
  TICKETING_QR_PUBLIC_KEY_PEM="$TKT_PUB_PEM"

start_svc read-projection-service \
  PROJECTION_MONGO_URI="mongodb://127.0.0.1:$MONGO_EXT_PORT/ticketing_projection?directConnection=true"

start_svc api-gateway \
  SERVER_PORT="$GW_PORT" \
  MANAGEMENT_PORT="$GW_MGMT" \
  INVENTORY_SERVICE_URL="http://127.0.0.1:$INV_PORT" \
  CATALOG_SERVICE_URL="http://127.0.0.1:$CAT_PORT" \
  GATEWAY_RATE_LIMIT_PER_MIN="$GATEWAY_RATE_LIMIT"

wait_wave \
  "payment-integration-service:9085:9185" \
  "booking-service:9087:9187" \
  "ticketing-service:9088:9188" \
  "read-projection-service:9089:0" \
  "api-gateway:$GW_MGMT:0"

echo "ALL_11_SERVICES_AND_8_GRPC_SERVERS_READY"
exit 0
