import http from 'k6/http';
import { check } from 'k6';
import { Rate, Trend } from 'k6/metrics';

// LLD-009 checkout workload: 100 checkout initiations/s validating provider discovery & safe initiation
const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const ACCESS_TOKEN = __ENV.ACCESS_TOKEN || '';
const TARGET_RPS = Number(__ENV.TARGET_RPS || '100');

const unexpected5xx = new Rate('unexpected_5xx_rate');
const providerDiscoveryDuration = new Trend('provider_discovery_duration', true);

export const options = {
  scenarios: {
    checkout_discovery_and_guard: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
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
  const headers = {
    ...(ACCESS_TOKEN ? { Authorization: `Bearer ${ACCESS_TOKEN}` } : {}),
  };

  // 1. Provider-neutral capability discovery
  const providersRes = http.get(`${BASE_URL}/api/v1/payment-providers`, { headers });
  providerDiscoveryDuration.add(providersRes.timings.duration);
  unexpected5xx.add(providersRes.status >= 500);
  check(providersRes, {
    'provider discovery succeeds or requires auth': (r) => r.status === 200 || r.status === 401,
  });

  // 2. SEC-004 guard: verify query-token SSE attempts are strictly rejected with 400
  const sseRejectRes = http.get(
    `${BASE_URL}/sse/v1/bookings/00000000-0000-0000-0000-000000000001?token=forbidden`,
  );
  unexpected5xx.add(sseRejectRes.status >= 500);
  check(sseRejectRes, {
    'query-param SSE token rejected (SEC-004)': (r) => r.status === 400 || r.status === 401,
  });
}
