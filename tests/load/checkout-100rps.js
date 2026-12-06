import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

/**
 * Credible checkout & payment initiation workload (LLD-009 / ISS-029).
 *
 * Key integrity rules:
 *  - Consumes distinct prepared bookings (1 booking per steady-state initiation) so
 *    throughput reflects fresh payment attempts rather than repeated 409 conflict loops.
 *  - Uses the real SSE route `/api/v1/bookings/{bookingId}/stream?token=forbidden` for SEC-004 guard checks.
 *  - Counts transport/timeout errors (status === 0) explicitly as failures.
 */
const BASE_URL = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/$/, '');
const SEED = __ENV.SEED_FILE ? JSON.parse(open(__ENV.SEED_FILE)) : null;
const PREPARED = SEED && Array.isArray(SEED.preparedCheckouts) ? SEED.preparedCheckouts : [];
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
const WARMUP_DURATION = __ENV.WARMUP_DURATION || '5s';
const STEADY_DURATION = __ENV.STEADY_DURATION || __ENV.DURATION || '30s';
const RUN_TAG = __ENV.RUN_TAG || `c${Date.now()}`;

const transportErrorRate = new Rate('transport_error_rate');
const unexpected5xxRate = new Rate('unexpected_5xx_rate');
const unexpectedErrorRate = new Rate('unexpected_error_rate');

const providerDiscoveryDuration = new Trend('provider_discovery_duration', true);
const paymentInitiationDuration = new Trend('payment_initiation_duration', true);

const paymentCollectedCount = new Counter('payment_initiations_collected');
const paymentPendingCount = new Counter('payment_initiations_pending');
const paymentBusinessRejected = new Counter('payment_initiations_business_rejected');
const paymentRateLimited = new Counter('payment_initiations_rate_limited');
const preparedExhaustedCount = new Counter('prepared_bookings_exhausted');
const sec004RejectedCount = new Counter('sec004_sse_query_token_rejected');

export const options = {
  scenarios: {
    warmup: {
      executor: 'constant-arrival-rate',
      rate: Math.max(5, Math.min(20, Math.floor(TARGET_RPS / 4))),
      timeUnit: '1s',
      duration: WARMUP_DURATION,
      preAllocatedVUs: 10,
      maxVUs: 40,
      tags: { phase: 'warmup' },
      exec: 'runCheckoutStep',
    },
    steady_state: {
      executor: 'constant-arrival-rate',
      startTime: WARMUP_DURATION,
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: STEADY_DURATION,
      preAllocatedVUs: Math.min(100, Math.max(10, TARGET_RPS)),
      maxVUs: Math.max(200, TARGET_RPS * 2),
      tags: { phase: 'steady' },
      exec: 'runCheckoutStep',
    },
  },
  thresholds: {
    'provider_discovery_duration{phase:steady}': ['p(99)<=250'],
    'payment_initiation_duration{phase:steady}': ['p(99)<=1500'],
    'unexpected_error_rate{phase:steady}': ['rate<=0.001'],
    'transport_error_rate{phase:steady}': ['rate==0'],
  },
};

function recordTransportAndServerStatus(res, phaseTags) {
  const isTransport = res.status === 0;
  const is5xx = res.status >= 500;
  transportErrorRate.add(isTransport, phaseTags);
  unexpected5xxRate.add(is5xx, phaseTags);
  unexpectedErrorRate.add(isTransport || is5xx, phaseTags);
}

export function runCheckoutStep() {
  const phase = exec.scenario.name === 'warmup' ? 'warmup' : 'steady';
  const phaseTags = { phase };
  const iter = exec.scenario.iterationInTest;
  const hasUniqueBooking = phase === 'steady' && iter < BOOKING_IDS.length;
  const token = ACCESS_TOKENS.length ? ACCESS_TOKENS[iter % ACCESS_TOKENS.length] : '';
  const headers = {
    'Content-Type': 'application/json',
    ...(token ? { Authorization: `Bearer ${token}` } : {}),
  };

  // 1. Provider-neutral capability discovery
  const providersRes = http.get(`${BASE_URL}/api/v1/payment-providers`, {
    headers,
    tags: { ...phaseTags, endpoint: 'payment_providers' },
    timeout: '5s',
  });
  providerDiscoveryDuration.add(providersRes.timings.duration, phaseTags);
  recordTransportAndServerStatus(providersRes, phaseTags);
  check(
    providersRes,
    {
      'provider discovery succeeds (200)': (r) => r.status === 200,
    },
    phaseTags,
  );

  // 2. Real fresh payment initiation (1 prepared booking per steady-state iteration)
  if (hasUniqueBooking && token) {
    const bookingId = BOOKING_IDS[iter];
    const payRes = http.post(
      `${BASE_URL}/api/v1/bookings/${bookingId}/payment-attempts`,
      JSON.stringify({
        preferredProviderCode: PROVIDER_CODE,
        idempotencyKey: `k6-pay-${RUN_TAG}-${bookingId}`,
        confirmImmediately: true,
      }),
      {
        headers,
        tags: { ...phaseTags, endpoint: 'payment_initiate' },
        timeout: '10s',
      },
    );
    paymentInitiationDuration.add(payRes.timings.duration, phaseTags);
    recordTransportAndServerStatus(payRes, phaseTags);

    if (payRes.status === 200 || payRes.status === 201) {
      let body = null;
      try {
        body = payRes.json();
      } catch (_) {
        body = null;
      }
      if (body && body.collectionStatus === 'COLLECTED') {
        paymentCollectedCount.add(1, phaseTags);
      } else {
        paymentPendingCount.add(1, phaseTags);
      }
    } else if (payRes.status === 429) {
      paymentRateLimited.add(1, phaseTags);
    } else if (payRes.status === 400 || payRes.status === 409 || payRes.status === 422) {
      paymentBusinessRejected.add(1, phaseTags);
    }

    check(
      payRes,
      {
        'payment initiation no transport/5xx error': (r) => r.status > 0 && r.status < 500,
      },
      phaseTags,
    );
  } else if (phase === 'steady' && BOOKING_IDS.length > 0) {
    preparedExhaustedCount.add(1, phaseTags);
  }

  // 3. SEC-004 guard: query-param JWT on real SSE stream path MUST be rejected (400 or 401)
  const targetBooking = BOOKING_IDS.length
    ? BOOKING_IDS[iter % BOOKING_IDS.length]
    : '00000000-0000-0000-0000-000000000001';
  const sseRejectRes = http.get(
    `${BASE_URL}/api/v1/bookings/${targetBooking}/stream?token=forbidden`,
    {
      tags: { ...phaseTags, endpoint: 'sse_sec004_guard' },
      timeout: '5s',
    },
  );
  recordTransportAndServerStatus(sseRejectRes, phaseTags);
  if (sseRejectRes.status === 400 || sseRejectRes.status === 401) {
    sec004RejectedCount.add(1, phaseTags);
  }
  check(
    sseRejectRes,
    {
      'query-param SSE token rejected (SEC-004)': (r) => r.status === 400 || r.status === 401,
    },
    phaseTags,
  );
}
