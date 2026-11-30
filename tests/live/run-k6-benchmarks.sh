#!/usr/bin/env bash
set -euo pipefail

ROOT="/mnt/f/Desktop/Ticket App/ticketing-server"
OUT_DIR="/var/tmp/ticketing-k6-results"
rm -rf "$OUT_DIR" && mkdir -p "$OUT_DIR" && chmod 777 "$OUT_DIR"
SEED_HOST="$ROOT/tests/live/load-seed.json"
cp "$SEED_HOST" "$OUT_DIR/load-seed.json" && chmod 644 "$OUT_DIR/load-seed.json"

echo "=== HARDWARE & RUNTIME ENVIRONMENT ==="
echo "CPU cores (WSL2): $(nproc)"
free -h
uname -a

capture_telemetry() {
  local label="$1"
  echo ""
  echo "=== TELEMETRY SNAPSHOT [$label] ==="
  echo "--- Top Docker Containers ---"
  docker stats --no-stream --format "{{.Name}}\tCPU={{.CPUPerc}}\tMEM={{.MemUsage}}" | sort | head -n 22
  echo "--- 11 JVM Services (CPU%, RSS_MB) ---"
  ps -eo pid,pcpu,rss,args | grep "ticketing-server/services/" | grep -v grep | awk '{
    svc="unknown";
    for (i=1;i<=NF;i++) if ($i ~ /services\/[^\/]+\/target/) { split($i,a,"/"); svc=a[length(a)-2]; }
    printf "%-30s PID=%-7s CPU=%5s%% RSS=%6.1fMB\n", svc, $1, $2, $3/1024.0
  }' | sort
  echo "--- SQS Queue Depths ---"
  for q in inventory-persistence.fifo booking-commands.fifo payment-commands.fifo ticketing-commands.fifo; do
    val=$(docker exec ticketing-live-localstack-1 awslocal --region ap-southeast-1 sqs get-queue-attributes \
      --queue-url "http://sqs.ap-southeast-1.localhost.localstack.cloud:4566/000000000000/$q" \
      --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible \
      --output json 2>/dev/null | tr -d '\n ')
    echo "  $q: $val"
  done
  echo "--- Kafka Consumer Group Lag (read-projection-service-v1) ---"
  docker exec ticketing-live-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --group read-projection-service-v1 2>/dev/null | head -n 15 || true
}

run_k6() {
  local name="$1"
  local script="$2"
  shift 2
  echo ""
  echo "================================================================="
  echo "▶ RUNNING k6 BENCHMARK: $name ($script)"
  echo "================================================================="
  docker run --rm --network host \
    -v "$ROOT/tests/load:/scripts:ro" \
    -v "$OUT_DIR:/out" \
    "$@" \
    grafana/k6:0.55.0 run \
    --summary-trend-stats="min,avg,med,p(90),p(95),p(99),max" \
    --summary-export="/out/${name}.json" \
    "/scripts/$script" || echo "(k6 exited non-zero — threshold/saturation captured in /out/${name}.json)"
  capture_telemetry "$name"
}

# 1A. Waiting Room + Public Snapshot (scaled 5% reference: 250 snapshot RPS + 83 waiting-room RPS)
run_k6 "01a-flash-sale-scale-0.05" "flash-sale-100k.js" \
  -e BASE_URL=http://127.0.0.1:8080 \
  -e SEED_FILE=/out/load-seed.json \
  -e SCALE_FACTOR=0.05 \
  -e DURATION=25s

# 1B. Waiting Room + Public Snapshot Saturation Probe (15% scale: 750 snapshot RPS + 250 waiting-room RPS)
run_k6 "01b-flash-sale-scale-0.15" "flash-sale-100k.js" \
  -e BASE_URL=http://127.0.0.1:8080 \
  -e SEED_FILE=/out/load-seed.json \
  -e SCALE_FACTOR=0.15 \
  -e DURATION=25s

# 2A. Reservation Hot Path at 250 RPS (sustained mid-load baseline)
run_k6 "02a-reservation-250rps" "reservation-500rps.js" \
  -e BASE_URL=http://127.0.0.1:8080 \
  -e SEED_FILE=/out/load-seed.json \
  -e TARGET_RPS=250 \
  -e DURATION=20s

# 2B. Reservation Hot Path at Full 500 RPS Target (LLD-009 target!)
run_k6 "02b-reservation-500rps" "reservation-500rps.js" \
  -e BASE_URL=http://127.0.0.1:8080 \
  -e SEED_FILE=/out/load-seed.json \
  -e TARGET_RPS=500 \
  -e DURATION=30s

# 3. Checkout / Payment Initiation at Full 100 RPS Target (LLD-009 target!)
run_k6 "03-checkout-100rps" "checkout-100rps.js" \
  -e BASE_URL=http://127.0.0.1:8080 \
  -e SEED_FILE=/out/load-seed.json \
  -e TARGET_RPS=100 \
  -e DURATION=30s

echo ""
echo "=== POST-LOAD INVENTORY CONSERVATION & DYNAMODB ZERO-POISON VERIFICATION ==="
sleep 4
PERF_ID=$(python3 -c "import json; print(json.load(open('$OUT_DIR/load-seed.json'))['perfId'])")
ADMIN_TOKEN=$(python3 -c "import json; print(json.load(open('$OUT_DIR/load-seed.json'))['adminToken'])")
echo "Inventory state for $PERF_ID:"
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" "http://127.0.0.1:8080/api/v1/admin/inventory/performances/$PERF_ID"
echo ""
echo "DynamoDB poison count for $PERF_ID:"
docker exec ticketing-live-localstack-1 awslocal --region ap-southeast-1 --endpoint-url http://dynamodb-local:8000 \
  dynamodb scan --table-name inventory_poison_staging \
  --filter-expression "begins_with(lane_key, :p)" \
  --expression-attribute-values "{\":p\":{\"S\":\"$PERF_ID\"}}" --output json

echo ""
echo "=== CONSOLIDATED K6 METRIC SUMMARY ==="
python3 - <<'PYEOF'
import glob, json, os
for path in sorted(glob.glob("/var/tmp/ticketing-k6-results/*.json")):
    if os.path.basename(path) == "load-seed.json":
        continue
    d = json.load(open(path))
    m = d.get("metrics", {})
    reqs = m.get("http_reqs", {})
    dur = m.get("http_req_duration", {})
    failed = m.get("http_req_failed", {})
    u5 = m.get("unexpected_5xx_rate", {})
    dropped = m.get("dropped_iterations", {})
    summary = {
        "benchmark": os.path.basename(path).replace(".json", ""),
        "http_reqs_count": reqs.get("count", 0),
        "achieved_rps": round(reqs.get("rate", 0.0), 2),
        "p50_ms": round(dur.get("med", 0.0), 2),
        "p90_ms": round(dur.get("p(90)", 0.0), 2),
        "p95_ms": round(dur.get("p(95)", 0.0), 2),
        "p99_ms": round(dur.get("p(99)", 0.0), 2),
        "max_ms": round(dur.get("max", 0.0), 2),
        "http_non2xx_rate": round(failed.get("value", 0.0), 4),
        "unexpected_5xx_rate": round(u5.get("value", 0.0), 5),
        "dropped_iterations": dropped.get("count", 0),
    }
    for extra in ["catalog_snapshot_duration", "queue_join_status_duration", "reserve_duration",
                  "provider_discovery_duration", "payment_initiation_duration",
                  "reservations_held", "reservations_processing", "reservations_business_rejected",
                  "payment_initiations_accepted", "payment_initiations_business_rejected"]:
        if extra in m:
            if "p(99)" in m[extra]:
                summary[extra] = {
                    "p50": round(m[extra].get("med", 0.0), 2),
                    "p95": round(m[extra].get("p(95)", 0.0), 2),
                    "p99": round(m[extra].get("p(99)", 0.0), 2),
                }
            elif "count" in m[extra]:
                summary[extra] = m[extra]["count"]
    print(json.dumps(summary))
PYEOF
