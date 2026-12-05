// SIS #4 load test (k6). Open model: k6 starts RATE requests per second whatever the latency is
// (ramping-arrival-rate), like real clients would. A closed model (fixed number of users waiting for
// answers) would slow down together with the system and hide the overload.
//
//   docker run --rm -i -v "$PWD/results/sis4:/out" grafana/k6 run \
//       -e BASE_URL=http://host.docker.internal:30080 -e PEAK=400 --summary-export=/out/k6-<name>.json - < k6/load.js
//
// Stages: warm-up 50 rps -> ramp to PEAK -> hold PEAK -> ramp down. PEAK and the timing are parameters.
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://host.docker.internal:30080';
const PEAK = parseInt(__ENV.PEAK || '400');
const HOLD = __ENV.HOLD || '90s';
const USERS = parseInt(__ENV.USERS || '1000000');
// Real traffic is skewed: active users get most notifications. 80 % of requests go to 20,000 "hot" users,
// 20 % to anyone. Without skew no cache helps (every look-up would be a different user).
const HOT_USERS = parseInt(__ENV.HOT_USERS || '20000');
const HOT_SHARE = parseFloat(__ENV.HOT_SHARE || '0.8');

const shed = new Counter('responses_503');      // requests the service refused on purpose (load shedding)

export const options = {
  scenarios: {
    notifications: {
      executor: 'ramping-arrival-rate',
      startRate: 20,
      timeUnit: '1s',
      preAllocatedVUs: 100,
      maxVUs: 300,                 // k6 runs on the same laptop: cap it so the load generator cannot eat the CPU
      stages: [
        { target: 50, duration: '30s' },      // warm-up: JIT, connection pools, cache
        { target: PEAK, duration: '60s' },    // ramp: HPA should start adding pods here
        { target: PEAK, duration: HOLD },     // hold: does the scaled-out system keep up?
        { target: 0, duration: '20s' },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],            // < 1 % errors (503 counts as an error)
    'http_req_duration{expected_response:true}': ['p(95)<200', 'p(99)<500'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const user = Math.random() < HOT_SHARE
    ? 1 + Math.floor(Math.random() * HOT_USERS)
    : 1 + Math.floor(Math.random() * USERS);
  const promo = Math.random() < 0.7;          // 70 % marketing (LOW, preference check), 30 % transactional
  const body = JSON.stringify({
    user_id: `u-${user}`,
    category: promo ? 'promo' : 'order_status',
    template_id: `tpl_${1 + (user % 50)}`,
    params: { order_id: `${__VU}-${__ITER}` },
    channels: ['push', 'email'],
    priority: promo ? 'low' : 'high',
  });
  const res = http.post(`${BASE_URL}/v1/notifications`, body, {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': `${__VU}-${__ITER}-${Date.now()}`,
    },
    timeout: '10s',
  });
  if (res.status === 503) {
    shed.add(1);
  }
  check(res, { 'accepted (202)': (r) => r.status === 202 });
}
