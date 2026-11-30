import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// LLD-009 reservation workload: 500 admitted attempts/s, qty 1-4 (mean 2.5), explicit Idempotency-Key
const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const SEED = __ENV.SEED_FILE ? JSON.parse(open(__ENV.SEED_FILE)) : null;
const ACCESS_TOKENS = (SEED && Array.isArray(SEED.reservationTokens) && SEED.reservationTokens.length)
  ? SEED.reservationTokens
  : (SEED && Array.isArray(SEED.customerTokens) && SEED.customerTokens.length)
    ? SEED.customerTokens
    : (__ENV.ACCESS_TOKENS || __ENV.ACCESS_TOKEN || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
const CAMPAIGN_ID = __ENV.CAMPAIGN_ID || (SEED && SEED.directCampId) || '00000000-0000-0000-0000-000000000001';
const PERFORMANCE_ID = __ENV.PERFORMANCE_ID || (SEED && SEED.perfId) || '00000000-0000-0000-0000-000000000002';
const OFFER_ID = __ENV.OFFER_ID || __ENV.CATEGORY_ID || (SEED && SEED.directOfferId) || '00000000-0000-0000-0000-000000000003';
const OFFER_VERSION = Number(__ENV.OFFER_VERSION || (SEED && SEED.directOfferVersion) || '1');
const TARGET_RPS = Number(__ENV.TARGET_RPS || '500');

const unexpected5xx = new Rate('unexpected_5xx_rate');
const reserveDuration = new Trend('reserve_duration', true);
const heldCount = new Counter('reservations_held');
const processingCount = new Counter('reservations_processing');
const businessRejectCount = new Counter('reservations_business_rejected');

export const options = {
  scenarios: {
    admitted_reservations: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Math.min(200, TARGET_RPS),
      maxVUs: Math.max(400, TARGET_RPS * 2),
    },
  },
  thresholds: {
    reserve_duration: ['p(99)<=500'],
    unexpected_5xx_rate: ['rate<=0.001'],
  },
};

export default function () {
  const qty = (__ITER % 4) + 1;
  const idempotencyKey = `k6-res-${__VU}-${__ITER}-${Date.now()}`;
  const token = ACCESS_TOKENS.length ? ACCESS_TOKENS[(__VU + __ITER) % ACCESS_TOKENS.length] : '';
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
    },
  );

  reserveDuration.add(res.timings.duration);
  unexpected5xx.add(res.status >= 500);

  if (res.status === 201) heldCount.add(1);
  else if (res.status === 202) processingCount.add(1);
  else if (res.status === 409 || res.status === 422 || res.status === 429) businessRejectCount.add(1);

  check(res, {
    'no unexpected 5xx': (r) => r.status < 500,
    'explicit protocol response': (r) => [201, 202, 400, 401, 403, 409, 422, 429].includes(r.status),
  });
}
