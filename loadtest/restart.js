// People read answers while the gateway restarts. Counts who gets an error, and for how long.
import http from 'k6/http';
import { Rate, Trend } from 'k6/metrics';

const answered = new Rate('answered');
const failedAt = new Trend('failed_at_ms');
const firstToken = new Trend('first_token_ms', true);

export const options = {
  scenarios: {
    users: {
      executor: 'constant-arrival-rate',
      rate: 60,
      timeUnit: '1s',
      duration: __ENV.DURATION || '20s',
      preAllocatedVUs: 600,
      gracefulStop: '20s',
    },
  },
  summaryTrendStats: ['p(50)', 'p(99)', 'min', 'max'],
};

export function setup() {
  return Date.now();
}

const body = JSON.stringify({ model: 'demo', stream: true, messages: [] });

export default function (start) {
  const asked = Date.now() - start;
  const res = http.post(`${__ENV.TARGET}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json' },
    timeout: '30s',
  });
  const ok = res.status === 200 && res.body.endsWith('[DONE]\n\n');
  answered.add(ok);
  if (ok) firstToken.add(res.timings.waiting);
  else failedAt.add(asked);
}
