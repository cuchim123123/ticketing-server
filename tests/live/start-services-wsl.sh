#!/usr/bin/env bash
set -euo pipefail

ROOT="/mnt/f/Desktop/Ticket App/ticketing-server"
JAVA_BIN="/var/tmp/ticketing-foundation-tools/java/bin/java"
LOG_DIR="/var/tmp/ticketing-live-logs"
PID_FILE="/var/tmp/ticketing-live-pids.txt"

mkdir -p "$LOG_DIR"
rm -f "$LOG_DIR"/*.log

# Clean any prior WSL instances
if [ -f "$PID_FILE" ]; then
  while read -r name pid; do
    [ -n "${pid:-}" ] && kill -9 "$pid" 2>/dev/null || true
  done < "$PID_FILE"
  rm -f "$PID_FILE"
fi

# Start local Stripe simulator (Python3 stdlib HTTP server inside WSL, zero node dependency needed!)
python3 -u - <<'PYEOF' >"$LOG_DIR/local-stripe-sim.log" 2>&1 &
import http.server, json, re, time, uuid

mode = "normal"
intents = {}

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass
    def _send(self, code, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        global mode
        path = self.path.split("?")[0]
        if path == "/_sim/health":
            return self._send(200, {"status": "UP", "mode": mode, "intents": len(intents)})
        m = re.match(r"^/v1/payment_intents/([^/]+)$", path)
        if m:
            if mode == "not_found":
                return self._send(404, {"error": {"code": "resource_missing", "message": "No such payment_intent"}})
            pid = m.group(1)
            return self._send(200, intents.get(pid, {"id": pid, "status": "processing"}))
        return self._send(404, {"error": "not_found"})
    def do_POST(self):
        global mode
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8") if length > 0 else ""
        path = self.path.split("?")[0]
        if path == "/_sim/mode":
            data = json.loads(raw) if raw else {}
            mode = data.get("mode", "normal")
            return self._send(200, {"mode": mode})
        if path == "/v1/payment_intents":
            pid = "pi_local_" + uuid.uuid4().hex[:16]
            rec = {"id": pid, "status": "requires_confirmation", "created": int(time.time())}
            intents[pid] = rec
            return self._send(200, rec)
        m = re.match(r"^/v1/payment_intents/([^/]+)/confirm$", path)
        if m:
            pid = m.group(1)
            rec = intents.get(pid, {"id": pid})
            rec["status"] = "succeeded"
            intents[pid] = rec
            return self._send(200, rec)
        m = re.match(r"^/v1/payment_intents/([^/]+)/cancel$", path)
        if m:
            pid = m.group(1)
            rec = intents.get(pid, {"id": pid})
            rec["status"] = "canceled"
            intents[pid] = rec
            return self._send(200, rec)
        if path == "/v1/refunds":
            rid = "re_local_" + uuid.uuid4().hex[:16]
            return self._send(200, {"id": rid, "status": "succeeded"})
        return self._send(404, {"error": "not_found"})

http.server.ThreadingHTTPServer(("0.0.0.0", 18099), Handler).serve_forever()
PYEOF
echo "local-stripe-sim $!" >> "$PID_FILE"
echo "Started local-stripe-sim (PID=$!) on 127.0.0.1:18099"

start_svc() {
  local name="$1"
  shift
  local jar="$ROOT/services/$name/target/$name-0.1.0.jar"
  env OTEL_TRACES_EXPORT_ENABLED=false \
      SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE=8 \
      IDENTITY_DB_MAX_POOL=8 \
      CATALOG_DB_MAX_POOL=8 \
      CAMPAIGN_DB_MAX_POOL=8 \
      PAYMENT_DB_MAX_POOL=8 \
      ADMISSION_DB_MAX_POOL=8 \
      AWS_ACCESS_KEY_ID=test \
      AWS_SECRET_ACCESS_KEY=test \
      AWS_REGION=ap-southeast-1 \
      AWS_DEFAULT_REGION=ap-southeast-1 \
      "$@" \
      nohup "$JAVA_BIN" -Xms96m -Xmx320m -jar "$jar" >"$LOG_DIR/$name.log" 2>&1 </dev/null &
  local pid=$!
  echo "$name $pid" >> "$PID_FILE"
  echo "Started $name (PID=$pid)"
}

# Start identity-service first so JWKS is live
start_svc identity-service
for i in $(seq 1 60); do
  if curl -fsS http://127.0.0.1:9082/actuator/health/readiness 2>/dev/null | grep -q UP; then
    echo "READY: identity-service (:8082 / mgmt :9082 / gRPC :9182)"
    break
  fi
  sleep 1
done

start_svc payment-egress-gateway \
  TICKETING_EGRESS_ALLOW_INSECURE_LOCAL_FOR_TESTS=true \
  TICKETING_EGRESS_ALLOWED_HOSTS_0=api.stripe.com \
  TICKETING_EGRESS_ALLOWED_HOSTS_1=127.0.0.1
start_svc inventory-reservation-service
start_svc event-catalog-service
start_svc sales-campaign-service
start_svc payment-integration-service \
  SERVER_ADDRESS=0.0.0.0 \
  STRIPE_SECRET_KEY=sk_test_local_e2e_only \
  STRIPE_WEBHOOK_SECRET=whsec_local_e2e_only \
  STRIPE_API_BASE_URL=http://127.0.0.1:18099 \
  PAYMENT_EGRESS_URL=http://127.0.0.1:8090
start_svc admission-service
start_svc booking-service
start_svc ticketing-service
start_svc read-projection-service
start_svc api-gateway SERVER_ADDRESS=0.0.0.0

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

echo "FAILED TO REACH READY STATE:"
for entry in "${SERVICES[@]}"; do
  IFS=":" read -r name mgmt grpc <<< "$entry"
  if [ "${READY[$name]:-0}" != "1" ]; then
    echo "=== FAILED: $name ==="
    tail -n 35 "$LOG_DIR/$name.log" || true
  fi
done
exit 1
