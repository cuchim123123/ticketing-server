import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';

// LLD-009 reference workload: 100k arrivals/60s (~1,667 joins/s) + offloaded snapshot reads
const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const CAMPAIGN_ID = __ENV.CAMPAIGN_ID || '00000000-0000-0000-0000-000000000001';
const ACCESS_TOKEN = __ENV.ACCESS_TOKEN || '';
const SCALE_FACTOR = Number(__ENV.SCALE_FACTOR || '0.05'); // Set SCALE_FACTOR=1 only on sized staging cluster

const unexpected5xx = new Rate('unexpected_5xx_rate');
const catalogLatency = new Trend('catalog_snapshot_duration', true);
const queueLatency = new Trend('queue_join_status_duration', true);

export const options = {
  scenarios: {
    public_catalog_snapshots: {
      executor: 'constant-arrival-rate',
      rate: Math.max(10, Math.round(5000 * SCALE_FACTOR)),
      timeUnit: '1s',
      duration: '60s',
      preAllocatedVUs: Math.max(20, Math.round(500 * SCALE_FACTOR)),
      maxVUs: Math.max(50, Math.round(2000 * SCALE_FACTOR)),
      exec: 'browsePublicSnapshot',
    },
    waiting_room_arrivals: {
      executor: 'ramping-arrival-rate',
      startRate: Math.max(5, Math.round(200 * SCALE_FACTOR)),
      timeUnit: '1s',
      preAllocatedVUs: Math.max(20, Math.round(1000 * SCALE_FACTOR)),
      maxVUs: Math.max(100, Math.round(5000 * SCALE_FACTOR)),
      stages: [
        { duration: '15s', target: Math.max(10, Math.round(1667 * SCALE_FACTOR)) },
        { duration: '45s', target: Math.max(10, Math.round(1667 * SCALE_FACTOR)) },
        { duration: '15s', target: 0 },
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
  const res = http.get(`${BASE_URL}/api/v1/public/snapshots/catalog`);
  catalogLatency.add(res.timings.duration);
  unexpected5xx.add(res.status >= 500);
  check(res, {
    'snapshot 200 or 404': (r) => r.status === 200 || r.status === 404,
  });
}

export function joinAndPollWaitingRoom() {
  const headers = {
    'Content-Type': 'application/json',
    ...(ACCESS_TOKEN ? { Authorization: `Bearer ${ACCESS_TOKEN}` } : {}),
  };
  const joinRes = http.post(
    `${BASE_URL}/api/v1/campaigns/${CAMPAIGN_ID}/queue/join`,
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
    sleep(1);
    const statusRes = http.get(`${BASE_URL}/api/v1/campaigns/${CAMPAIGN_ID}/queue/me`, { headers });
    queueLatency.add(statusRes.timings.duration);
    unexpected5xx.add(statusRes.status >= 500);
  }
}
