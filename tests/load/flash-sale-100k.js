import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

/**
 * Flash-sale public snapshot & waiting-room arrival workload (LLD-009 / ISS-029).
 *
 * Important posture note:
 *  - In production, `/api/v1/public/catalog-snapshot` is served through CDN/S3 origin shielding.
 *  - When testing directly against `api-gateway` from a single loopback IP, `ProxyRequestHandler`
 *    applies `GATEWAY_RATE_LIMIT_PER_MIN` per client IP for unauthenticated requests and per userId
 *    for authenticated requests. Raise `GATEWAY_RATE_LIMIT_PER_MIN` explicitly when load-testing
 *    origin snapshot throughput from localhost, or read `catalog_snapshot_429` separately from `200`.
 *  - Transport/timeout errors (`status === 0`) are always counted as failures.
 */
const BASE_URL = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/$/, '');
const SEED = __ENV.SEED_FILE ? JSON.parse(open(__ENV.SEED_FILE)) : null;
const CAMPAIGN_ID =
  __ENV.CAMPAIGN_ID || (SEED && SEED.ctrlCampId) || '00000000-0000-0000-0000-000000000001';
const ACCESS_TOKENS =
  SEED && Array.isArray(SEED.customerTokens) && SEED.customerTokens.length
    ? SEED.customerTokens
    : (__ENV.ACCESS_TOKENS || __ENV.ACCESS_TOKEN || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);

const SCALE_FACTOR = Number(__ENV.SCALE_FACTOR || '0.05');
const DURATION = __ENV.DURATION || '30s';
const WARMUP_DURATION = __ENV.WARMUP_DURATION || '5s';

const transportErrorRate = new Rate('transport_error_rate');
const unexpected5xxRate = new Rate('unexpected_5xx_rate');
const unexpectedErrorRate = new Rate('unexpected_error_rate');

const catalogLatency = new Trend('catalog_snapshot_duration', true);
const queueLatency = new Trend('queue_join_status_duration', true);

const catalog200 = new Counter('catalog_snapshot_200');
const catalog404 = new Counter('catalog_snapshot_404');
const catalog429 = new Counter('catalog_snapshot_429');
const queueJoined = new Counter('waiting_room_joined');
const queueStatusOk = new Counter('waiting_room_status_ok');
const queueConflict = new Counter('waiting_room_conflict_409');
const queue429 = new Counter('waiting_room_rate_limited_429');

export const options = {
  scenarios: {
    public_catalog_snapshots: {
      executor: 'constant-arrival-rate',
      startTime: WARMUP_DURATION,
      rate: Math.max(10, Math.round(5000 * SCALE_FACTOR)),
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(20, Math.round(500 * SCALE_FACTOR)),
      maxVUs: Math.max(60, Math.round(2000 * SCALE_FACTOR)),
      tags: { phase: 'steady' },
      exec: 'browsePublicSnapshot',
    },
    waiting_room_arrivals: {
      executor: 'ramping-arrival-rate',
      startRate: Math.max(5, Math.round(200 * SCALE_FACTOR)),
      timeUnit: '1s',
      preAllocatedVUs: Math.max(20, Math.round(600 * SCALE_FACTOR)),
      maxVUs: Math.max(100, Math.round(2500 * SCALE_FACTOR)),
      stages: [
        { duration: WARMUP_DURATION, target: Math.max(10, Math.round(500 * SCALE_FACTOR)) },
        { duration: DURATION, target: Math.max(10, Math.round(1667 * SCALE_FACTOR)) },
        { duration: '5s', target: 0 },
      ],
      tags: { phase: 'steady' },
      exec: 'joinAndPollWaitingRoom',
    },
  },
  thresholds: {
    catalog_snapshot_duration: ['p(99)<=250'],
    queue_join_status_duration: ['p(99)<=300'],
    unexpected_error_rate: ['rate<=0.001'],
    transport_error_rate: ['rate==0'],
  },
};

function recordErrors(res) {
  const isTransport = res.status === 0;
  const is5xx = res.status >= 500;
  transportErrorRate.add(isTransport);
  unexpected5xxRate.add(is5xx);
  unexpectedErrorRate.add(isTransport || is5xx);
}

export function browsePublicSnapshot() {
  const res = http.get(`${BASE_URL}/api/v1/public/catalog-snapshot`, {
    tags: { endpoint: 'catalog_snapshot' },
    timeout: '5s',
  });
  catalogLatency.add(res.timings.duration);
  recordErrors(res);

  if (res.status === 200) catalog200.add(1);
  else if (res.status === 404) catalog404.add(1);
  else if (res.status === 429) catalog429.add(1);

  check(res, {
    'no transport/5xx error': (r) => r.status > 0 && r.status < 500,
    'snapshot 200 or 404 (not silently rate-limited)': (r) => r.status === 200 || r.status === 404,
  });
}

export function joinAndPollWaitingRoom() {
  const iter = exec.scenario.iterationInTest;
  const token = ACCESS_TOKENS.length ? ACCESS_TOKENS[iter % ACCESS_TOKENS.length] : '';
  const headers = {
    'Content-Type': 'application/json',
    ...(token ? { Authorization: `Bearer ${token}` } : {}),
  };

  const joinRes = http.post(
    `${BASE_URL}/api/v1/waiting-rooms/${CAMPAIGN_ID}/entries`,
    JSON.stringify({}),
    { headers, tags: { endpoint: 'waiting_room_join' }, timeout: '5s' },
  );
  queueLatency.add(joinRes.timings.duration);
  recordErrors(joinRes);

  if (joinRes.status === 200 || joinRes.status === 201) queueJoined.add(1);
  else if (joinRes.status === 409) queueConflict.add(1);
  else if (joinRes.status === 429) queue429.add(1);

  check(joinRes, {
    'join no transport/5xx error': (r) => r.status > 0 && r.status < 500,
    'join accepted or explicit queue policy': (r) =>
      r.status === 200 || r.status === 201 || r.status === 409 || r.status === 429,
  });

  if (joinRes.status === 200 || joinRes.status === 201) {
    sleep(0.2);
    const statusRes = http.get(`${BASE_URL}/api/v1/waiting-rooms/${CAMPAIGN_ID}/status`, {
      headers,
      tags: { endpoint: 'waiting_room_status' },
      timeout: '5s',
    });
    queueLatency.add(statusRes.timings.duration);
    recordErrors(statusRes);
    if (statusRes.status === 200) queueStatusOk.add(1);
    else if (statusRes.status === 429) queue429.add(1);
  }
}
