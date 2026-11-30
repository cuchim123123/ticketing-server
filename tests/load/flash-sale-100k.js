import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';

// LLD-009 reference workload: 100k arrivals/60s (~1,667 joins/s) + offloaded snapshot reads
const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const SEED = __ENV.SEED_FILE ? JSON.parse(open(__ENV.SEED_FILE)) : null;
const CAMPAIGN_ID = __ENV.CAMPAIGN_ID || (SEED && SEED.ctrlCampId) || '00000000-0000-0000-0000-000000000001';
const ACCESS_TOKENS = (SEED && Array.isArray(SEED.customerTokens) && SEED.customerTokens.length)
  ? SEED.customerTokens
  : (__ENV.ACCESS_TOKENS || __ENV.ACCESS_TOKEN || '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean);
const SCALE_FACTOR = Number(__ENV.SCALE_FACTOR || '0.05'); // Set SCALE_FACTOR=1 only on sized staging cluster
const DURATION = __ENV.DURATION || '30s';

const unexpected5xx = new Rate('unexpected_5xx_rate');
const catalogLatency = new Trend('catalog_snapshot_duration', true);
const queueLatency = new Trend('queue_join_status_duration', true);

export const options = {
  scenarios: {
    public_catalog_snapshots: {
      executor: 'constant-arrival-rate',
      rate: Math.max(10, Math.round(5000 * SCALE_FACTOR)),
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(20, Math.round(500 * SCALE_FACTOR)),
      maxVUs: Math.max(60, Math.round(2000 * SCALE_FACTOR)),
      exec: 'browsePublicSnapshot',
    },
    waiting_room_arrivals: {
      executor: 'ramping-arrival-rate',
      startRate: Math.max(5, Math.round(200 * SCALE_FACTOR)),
      timeUnit: '1s',
      preAllocatedVUs: Math.max(20, Math.round(600 * SCALE_FACTOR)),
      maxVUs: Math.max(100, Math.round(2500 * SCALE_FACTOR)),
      stages: [
        { duration: '10s', target: Math.max(10, Math.round(1667 * SCALE_FACTOR)) },
        { duration: '20s', target: Math.max(10, Math.round(1667 * SCALE_FACTOR)) },
        { duration: '5s', target: 0 },
      ],
      exec: 'joinAndPollWaitingRoom',
    },
  },
  thresholds: {
    catalog_snapshot_duration: ['p(99)<=250'],
    queue_join_status_duration: ['p(99)<=300'],
    unexpected_5xx_rate: ['rate<=0.001'],
  },
};

export function browsePublicSnapshot() {
  const res = http.get(`${BASE_URL}/api/v1/public/catalog-snapshot`);
  catalogLatency.add(res.timings.duration);
  unexpected5xx.add(res.status >= 500);
  check(res, {
    'snapshot 200 or 404': (r) => r.status === 200 || r.status === 404,
  });
}

export function joinAndPollWaitingRoom() {
  const token = ACCESS_TOKENS.length ? ACCESS_TOKENS[(__VU + __ITER) % ACCESS_TOKENS.length] : '';
  const headers = {
    'Content-Type': 'application/json',
    ...(token ? { Authorization: `Bearer ${token}` } : {}),
  };
  const joinRes = http.post(
    `${BASE_URL}/api/v1/waiting-rooms/${CAMPAIGN_ID}/entries`,
    JSON.stringify({}),
    { headers },
  );
  queueLatency.add(joinRes.timings.duration);
  unexpected5xx.add(joinRes.status >= 500);
  check(joinRes, {
    'join accepted or controlled backpressure': (r) =>
      r.status === 200 || r.status === 201 || r.status === 409 || r.status === 429,
  });

  if (joinRes.status === 200 || joinRes.status === 201) {
    sleep(0.2);
    const statusRes = http.get(`${BASE_URL}/api/v1/waiting-rooms/${CAMPAIGN_ID}/status`, { headers });
    queueLatency.add(statusRes.timings.duration);
    unexpected5xx.add(statusRes.status >= 500);
  }
}
