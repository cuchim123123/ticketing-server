import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// LLD-009 checkout workload: 100 payment initiations/s + provider capability discovery & SEC-004 guard
const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const SEED = __ENV.SEED_FILE ? JSON.parse(open(__ENV.SEED_FILE)) : null;
const PREPARED = (SEED && Array.isArray(SEED.preparedCheckouts)) ? SEED.preparedCheckouts : [];
const ACCESS_TOKENS = PREPARED.length
  ? PREPARED.map((p) => p.token)
  : (__ENV.ACCESS_TOKENS || __ENV.ACCESS_TOKEN || '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean);
const BOOKING_IDS = PREPARED.length
  ? PREPARED.map((p) => p.bookingId)
  : (__ENV.BOOKING_IDS || '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean);
const PROVIDER_CODE = __ENV.PROVIDER_CODE || 'STRIPE';
const TARGET_RPS = Number(__ENV.TARGET_RPS || '100');

const unexpected5xx = new Rate('unexpected_5xx_rate');
const providerDiscoveryDuration = new Trend('provider_discovery_duration', true);
const paymentInitiationDuration = new Trend('payment_initiation_duration', true);
const paymentAcceptedCount = new Counter('payment_initiations_accepted');
const paymentBusinessRejected = new Counter('payment_initiations_business_rejected');

export const options = {
  scenarios: {
    checkout_discovery_and_initiation: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Math.min(100, TARGET_RPS),
      maxVUs: Math.max(200, TARGET_RPS * 2),
    },
  },
  thresholds: {
    provider_discovery_duration: ['p(99)<=250'],
    unexpected_5xx_rate: ['rate<=0.001'],
  },
};

export default function () {
  const idx = __VU + __ITER;
  const token = ACCESS_TOKENS.length ? ACCESS_TOKENS[idx % ACCESS_TOKENS.length] : '';
  const headers = {
    'Content-Type': 'application/json',
    ...(token ? { Authorization: `Bearer ${token}` } : {}),
  };

  // 1. Provider-neutral capability discovery
  const providersRes = http.get(`${BASE_URL}/api/v1/payment-providers`, { headers });
  providerDiscoveryDuration.add(providersRes.timings.duration);
  unexpected5xx.add(providersRes.status >= 500);
  check(providersRes, {
    'provider discovery succeeds': (r) => r.status === 200 || r.status === 401,
  });

  // 2. Real payment initiation through api-gateway -> payment-integration-service -> payment-egress-gateway
  if (BOOKING_IDS.length > 0 && token) {
    const bookingId = BOOKING_IDS[idx % BOOKING_IDS.length];
    const payRes = http.post(
      `${BASE_URL}/api/v1/bookings/${bookingId}/payment-attempts`,
      JSON.stringify({
        preferredProviderCode: PROVIDER_CODE,
        idempotencyKey: `k6-pay-${bookingId}-${idx}`,
        confirmImmediately: true,
      }),
      { headers },
    );
    paymentInitiationDuration.add(payRes.timings.duration);
    unexpected5xx.add(payRes.status >= 500);
    if (payRes.status === 200 || payRes.status === 201) paymentAcceptedCount.add(1);
    else if (payRes.status === 400 || payRes.status === 409 || payRes.status === 429) paymentBusinessRejected.add(1);
    check(payRes, {
      'payment initiation no 5xx': (r) => r.status < 500,
    });
  }

  // 3. SEC-004 guard: verify query-token SSE attempts are strictly rejected
  const sseRejectRes = http.get(
    `${BASE_URL}/sse/v1/bookings/00000000-0000-0000-0000-000000000001?token=forbidden`,
  );
  unexpected5xx.add(sseRejectRes.status >= 500);
  check(sseRejectRes, {
    'query-param SSE token rejected (SEC-004)': (r) => r.status === 400 || r.status === 401,
  });
}
