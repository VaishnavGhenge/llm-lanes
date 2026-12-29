// A steady number of answers a second, from five users.
import http from 'k6/http';
import { Rate, Trend } from 'k6/metrics';

const answered = new Rate('answered');
const firstToken = new Trend('first_token_ms', true);
const whole = new Trend('whole_answer_ms', true);

export const options = {
  scenarios: {
    users: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 60),
      timeUnit: '1s',
      duration: __ENV.DURATION || '16s',
      preAllocatedVUs: 900,
      gracefulStop: '15s',
    },
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
};

const body = JSON.stringify({ model: 'demo', stream: true, messages: [] });

export default function () {
  const res = http.post(`${__ENV.TARGET}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json', 'x-gateway-user': `user-${__VU % 5}` },
    timeout: '30s',
  });
  const ok = res.status === 200 && res.body.endsWith('[DONE]\n\n');
  answered.add(ok);
  if (ok) {
    firstToken.add(res.timings.waiting);
    whole.add(res.timings.duration);
  }
}
