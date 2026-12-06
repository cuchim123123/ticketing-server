import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

/**
 * Credible single-hot-offer reservation workload (ADR-002 / LLD-009 / ISS-029).
 *
 * Key integrity rules:
 *  - Targets ONE hot performance & ONE hot offer with distinct eligible customers per write
 *    so steady-state throughput measures real fresh 201 HELD mutations, NOT 409 limit rejections.
 *  - Separates warm-up ({ phase: 'warmup' }) from fixed-duration steady-state ({ phase: 'steady' }).
 *  - Never masks transport/timeout errors (status === 0 is counted explicitly as a failure).
 *  - Reports per-outcome counters and p50/p95/p99 latency trends separately for:
 *      201 HELD (fresh), 201 REPLAYED, 202 PROCESSING (+ async operation poll convergence),
 *      409/422 business rejections, 429 rate-limited, 401/403 auth errors, and 0/5xx unexpected errors.
 */
const BASE_URL = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/$/, '');
const SEED = __ENV.SEED_FILE ? JSON.parse(open(__ENV.SEED_FILE)) : null;
const ACCESS_TOKENS =
  SEED && Array.isArray(SEED.reservationTokens) && SEED.reservationTokens.length
    ? SEED.reservationTokens
    : SEED && Array.isArray(SEED.customerTokens) && SEED.customerTokens.length
      ? SEED.customerTokens
      : (__ENV.ACCESS_TOKENS || __ENV.ACCESS_TOKEN || '')
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean);

const CAMPAIGN_ID =
  __ENV.CAMPAIGN_ID || (SEED && SEED.directCampId) || '00000000-0000-0000-0000-000000000001';
const PERFORMANCE_ID =
  __ENV.PERFORMANCE_ID || (SEED && SEED.perfId) || '00000000-0000-0000-0000-000000000002';
const OFFER_ID =
  __ENV.OFFER_ID ||
  __ENV.CATEGORY_ID ||
  (SEED && SEED.directOfferId) ||
  '00000000-0000-0000-0000-000000000003';
const OFFER_VERSION = Number(__ENV.OFFER_VERSION || (SEED && SEED.directOfferVersion) || '1');
const TARGET_RPS = Number(__ENV.TARGET_RPS || '500');
const WARMUP_RPS = Number(__ENV.WARMUP_RPS || String(Math.max(5, Math.min(50, Math.floor(TARGET_RPS / 4)))));
const WARMUP_DURATION = __ENV.WARMUP_DURATION || '10s';
const STEADY_DURATION = __ENV.STEADY_DURATION || __ENV.DURATION || '30s';
const QUANTITY_MIN = Number(__ENV.QTY_MIN || '1');
const QUANTITY_MAX = Number(__ENV.QTY_MAX || '2');
const POLL_202 = (__ENV.POLL_202 || 'true').toLowerCase() !== 'false';
const POLL_202_TIMEOUT_MS = Number(__ENV.POLL_202_TIMEOUT_MS || '5000');
const ALLOW_TOKEN_WRAP = (__ENV.ALLOW_TOKEN_WRAP || 'true').toLowerCase() !== 'false';
const RUN_TAG = __ENV.RUN_TAG || `r${Date.now()}`;

const transportErrorRate = new Rate('transport_error_rate');
const unexpected5xxRate = new Rate('unexpected_5xx_rate');
const unexpectedErrorRate = new Rate('unexpected_error_rate');

const reserveAllDuration = new Trend('reserve_duration', true);
const reserveHeldDuration = new Trend('reserve_held_duration', true);
const reserveProcessingDuration = new Trend('reserve_processing_duration', true);
const reserveBusinessRejectDuration = new Trend('reserve_business_reject_duration', true);
const processingConvergenceDuration = new Trend('processing_convergence_duration', true);

const heldCount = new Counter('reservations_held');
const replayedCount = new Counter('reservations_replayed');
const processingCount = new Counter('reservations_processing');
const processingConvergedHeld = new Counter('processing_converged_held');
const processingConvergedTimeout = new Counter('processing_converged_timeout');
const businessRejectCount = new Counter('reservations_business_rejected');
const rateLimitedCount = new Counter('reservations_rate_limited');
const authErrorCount = new Counter('reservations_auth_error');
const unexpectedErrorCount = new Counter('reservations_unexpected_error');
const tokenWrappedCount = new Counter('customer_token_wrapped');

export const options = {
  scenarios: {
    warmup: {
      executor: 'constant-arrival-rate',
      rate: WARMUP_RPS,
      timeUnit: '1s',
      duration: WARMUP_DURATION,
      preAllocatedVUs: Math.min(50, Math.max(10, WARMUP_RPS)),
      maxVUs: Math.max(100, WARMUP_RPS * 2),
      tags: { phase: 'warmup' },
      exec: 'reserveOnce',
    },
    steady_state: {
      executor: 'constant-arrival-rate',
      startTime: WARMUP_DURATION,
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: STEADY_DURATION,
      preAllocatedVUs: Math.min(250, Math.max(20, TARGET_RPS)),
      maxVUs: Math.max(400, TARGET_RPS * 2),
      tags: { phase: 'steady' },
      exec: 'reserveOnce',
    },
  },
  thresholds: {
    'reserve_held_duration{phase:steady}': ['p(99)<=500'],
    'unexpected_error_rate{phase:steady}': ['rate<=0.001'],
    'transport_error_rate{phase:steady}': ['rate==0'],
  },
};

function selectCustomerToken(iterIdx) {
  if (!ACCESS_TOKENS.length) return '';
  if (iterIdx >= ACCESS_TOKENS.length) {
    tokenWrappedCount.add(1);
    if (!ALLOW_TOKEN_WRAP) {
      return '';
    }
  }
  return ACCESS_TOKENS[iterIdx % ACCESS_TOKENS.length];
}

function pollProcessingOperation(operationId, token, phaseTags) {
  const deadline = Date.now() + POLL_202_TIMEOUT_MS;
  const started = Date.now();
  while (Date.now() < deadline) {
    sleep(0.15);
    const pollRes = http.get(`${BASE_URL}/api/v1/reservations/operations/${operationId}`, {
      headers: token ? { Authorization: `Bearer ${token}` } : {},
      tags: { ...phaseTags, endpoint: 'poll_operation' },
      timeout: '5s',
    });
    if (pollRes.status === 200) {
      let body = null;
      try {
        body = pollRes.json();
      } catch (_) {
        body = null;
      }
      if (body && (body.durableJournaled === true || body.status === 'HELD')) {
        processingConvergedHeld.add(1, phaseTags);
        processingConvergenceDuration.add(Date.now() - started, phaseTags);
        return true;
      }
    }
  }
  processingConvergedTimeout.add(1, phaseTags);
  return false;
}

export function reserveOnce() {
  const phase = exec.scenario.name === 'warmup' ? 'warmup' : 'steady';
  const phaseTags = { phase };
  const globalIter = exec.scenario.iterationInTest + (phase === 'steady' ? 100000 : 0);
  const token = selectCustomerToken(exec.scenario.iterationInTest);
  const span = Math.max(1, QUANTITY_MAX - QUANTITY_MIN + 1);
  const qty = QUANTITY_MIN + (globalIter % span);
  const idempotencyKey = `k6-${RUN_TAG}-${phase}-${__VU}-${globalIter}`;

  const res = http.post(
    `${BASE_URL}/api/v1/reservations`,
    JSON.stringify({
      campaignId: CAMPAIGN_ID,
      performanceId: PERFORMANCE_ID,
      items: [{ offerId: OFFER_ID, offerVersion: OFFER_VERSION, quantity: qty }],
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': idempotencyKey,
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
      },
      tags: { ...phaseTags, endpoint: 'reserve' },
      timeout: '10s',
    },
  );

  const isTransportErr = res.status === 0;
  const is5xx = res.status >= 500;
  const isUnexpected = isTransportErr || is5xx;

  reserveAllDuration.add(res.timings.duration, phaseTags);
  transportErrorRate.add(isTransportErr, phaseTags);
  unexpected5xxRate.add(is5xx, phaseTags);
  unexpectedErrorRate.add(isUnexpected, phaseTags);

  let parsed = null;
  if (res.status === 201 || res.status === 202) {
    try {
      parsed = res.json();
    } catch (_) {
      parsed = null;
    }
  }

  if (res.status === 201) {
    if (parsed && parsed.replayed === true) {
      replayedCount.add(1, phaseTags);
    } else {
      heldCount.add(1, phaseTags);
      reserveHeldDuration.add(res.timings.duration, phaseTags);
    }
  } else if (res.status === 202) {
    processingCount.add(1, phaseTags);
    reserveProcessingDuration.add(res.timings.duration, phaseTags);
    if (POLL_202 && parsed && parsed.operationId) {
      pollProcessingOperation(parsed.operationId, token, phaseTags);
    }
  } else if (res.status === 409 || res.status === 422) {
    businessRejectCount.add(1, phaseTags);
    reserveBusinessRejectDuration.add(res.timings.duration, phaseTags);
  } else if (res.status === 429) {
    rateLimitedCount.add(1, phaseTags);
  } else if (res.status === 401 || res.status === 403) {
    authErrorCount.add(1, phaseTags);
  } else {
    unexpectedErrorCount.add(1, phaseTags);
  }

  check(
    res,
    {
      'no transport error (status != 0)': (r) => r.status !== 0,
      'no unexpected 5xx': (r) => r.status > 0 && r.status < 500,
      'reservation protocol status': (r) => [201, 202, 409, 422, 429].includes(r.status),
    },
    phaseTags,
  );
}
