# Load & Flash-Sale Benchmark Suite (`k6` — `LLD-009` / `ISS-029`)

This directory contains business-operation load tests for the ticketing platform. Each script separates warm-up from fixed-duration steady-state measurement, counts transport/timeout errors (`status === 0`) explicitly as failures, and reports per-outcome counters and `p50/p95/p99` latency trends rather than collapsing `201 HELD`, `202 PROCESSING`, `409` rejections, and `429` throttling into generic HTTP request rates.

## Workloads

| Script | Business Workload | Tracked Outcomes & Thresholds |
|---|---|---|
| `reservation-500rps.js` | Single hot performance & offer; unique eligible customer per write; warm-up (`10s`) + steady-state (`30s`); async `GET /api/v1/reservations/operations/{id}` convergence polling for `202 PROCESSING` | `reservations_held`, `reservations_replayed`, `reservations_processing`, `processing_converged_held`, `reservations_business_rejected`, `reservations_rate_limited`, `transport_error_rate == 0`, `unexpected_error_rate <= 0.1%`, `reserve_held_duration{phase:steady} p99 <= 500ms` |
| `checkout-100rps.js` | Distinct prepared bookings (1 booking per steady-state initiation) through `api-gateway -> payment-integration-service -> payment-egress-gateway`, provider discovery, and `SEC-004` SSE query-token rejection (`/api/v1/bookings/{id}/stream?token=forbidden`) | `payment_initiations_collected`, `payment_initiations_pending`, `payment_initiations_business_rejected`, `sec004_sse_query_token_rejected`, `transport_error_rate == 0`, `unexpected_error_rate <= 0.1%` |
| `flash-sale-100k.js` | Public catalog snapshot reads + controlled waiting-room `POST /entries` & `GET /status` ramp | `catalog_snapshot_200` vs `catalog_snapshot_429`, `waiting_room_joined`, `waiting_room_status_ok`, `waiting_room_429`, `transport_error_rate == 0`, `unexpected_error_rate <= 0.1%` |

## Important Execution Notes

1. **Unique Customer Seeding:** Run `node tests/live/seed-load-and-web.mjs` first so `SEED_FILE` contains enough unique buyer JWTs and pre-prepared bookings for the steady-state window (avoiding artificial `409` limit rejections). The seed file is written outside the Git tree (`0600` permissions) with no plaintext passwords.
2. **Loopback Rate-Limit Posture:** `api-gateway` applies `GATEWAY_RATE_LIMIT_PER_MIN` per authenticated user (`u:<userId>:<target>`) and per client IP (`ip:<clientIp>:<target>`) for unauthenticated routes. When running `flash-sale-100k.js` directly against localhost (without CloudFront/S3 caching), explicitly raise `GATEWAY_RATE_LIMIT_PER_MIN` if testing origin snapshot throughput rather than rate-limiter behavior.
3. **Local Emulators vs. Managed AWS:** Local measurements against DynamoDB Local (`amazon/dynamodb-local:2.5.4`, single-writer SQLite engine) and LocalStack SQS FIFO characterize single-host container behavior and functional correctness, **not** managed AWS DynamoDB/ElastiCache/SQS scaling limits. See [`docs/verification/live-runtime-evidence.md`](../../docs/verification/live-runtime-evidence.md) for measured local numbers, isolated component bottleneck measurements, and the external AWS staging benchmark procedure.

## Example Usage

```bash
# 1. Seed unique buyers + prepared bookings outside repo (0600)
SEED_OUT=/tmp/ticketing-load-seed.json NUM_CUSTOMERS=800 NUM_CHECKOUTS=120 \
  node tests/live/seed-load-and-web.mjs

# 2. Run reservation steady-state workload against single hot offer
BASE_URL=http://127.0.0.1:8080 \
SEED_FILE=/tmp/ticketing-load-seed.json \
TARGET_RPS=50 \
WARMUP_DURATION=10s \
STEADY_DURATION=30s \
k6 run --summary-trend-stats="min,avg,med,p(90),p(95),p(99),max" tests/load/reservation-500rps.js
```
