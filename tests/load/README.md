# Load & Flash-Sale Benchmark Suite (k6 — P10 / LLD-009)

> **Benchmark Status Notice:** These scripts encode the `REQ-004–012` / `LLD-009` provisional workload shapes and SLO thresholds. **They have not yet been executed against a scaled multi-AZ staging environment** (local workstation Docker daemon is offline). Do not cite these threshold definitions as achieved production performance numbers until executed against an instrumented deployment and raw telemetry is recorded.

## Workloads

| Script | Workload Shape (`LLD-009`) | Provisional SLO Thresholds |
|---|---|---|
| `flash-sale-100k.js` | Ramp toward 100k waiting-room arrivals / 60s; offloaded public catalog snapshots + adaptive queue status polling | Catalog/snapshot `p99 <= 250ms`; Queue join/status `p99 <= 300ms`; unexpected `5xx <= 0.1%` |
| `reservation-500rps.js` | 500 admitted reservation attempts/s with `Idempotency-Key`, multi-category baskets (qty 1–4, mean 2), handling `201 HELD`, `202 PROCESSING`, and explicit business rejections separately from `5xx` | Reserve accept/explicit reject `p99 <= 500ms`; unexpected `5xx <= 0.1%` |
| `checkout-100rps.js` | 100 checkout initiations/s against provider sandbox/simulator + Bearer-only SSE stream validation + `no-store` QR credential check, proving bulkhead isolation from hot-sale bursts | Unexpected `5xx <= 0.1%`; unaffected campaign baseline latency `<= 2x` unloaded |

## Usage

```bash
# Example smoke run against local API Gateway (after starting Docker profiles + services)
BASE_URL=http://127.0.0.1:8080 \
ACCESS_TOKEN=<rs256-jwt> \
CAMPAIGN_ID=<uuid> \
PERFORMANCE_ID=<uuid> \
CATEGORY_ID=<uuid> \
k6 run --vus 50 --duration 60s tests/load/reservation-500rps.js
```
