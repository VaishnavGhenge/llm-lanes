// Sends more requests than the provider accepts, and compares ways of coping.
import http from 'k6/http';
import { sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const PATIENCE_MS = 3000;
const TARGET = __ENV.TARGET || 'http://127.0.0.1:9000';
const POLICY = __ENV.POLICY || 'none';
const answered = new Rate('answered');
const ttft = new Trend('ttft_ms', true);

export const options = {
  scenarios: {
    users: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 100),
      timeUnit: '1s',
      duration: __ENV.DURATION || '8s',
      preAllocatedVUs: 700,
      gracefulStop: '10s',
    },
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
};

const body = JSON.stringify({ model: __ENV.MODEL || 'demo', stream: true, messages: [] });
const params = { headers: { 'Content-Type': 'application/json' }, timeout: '30s' };

function pause(attempt) {
  if (POLICY === 'immediate') return 0;
  if (POLICY === 'backoff') return 100 * 2 ** attempt * (0.5 + Math.random());
  return Infinity;
}

export default function () {
  const started = Date.now();
  for (let attempt = 0; ; attempt++) {
    const sent = Date.now();
    const res = http.post(`${TARGET}/v1/chat/completions`, body, params);
    if (res.status === 200 && res.body.endsWith('[DONE]\n\n')) {
      answered.add(true);
      ttft.add(sent - started + res.timings.waiting);
      return;
    }
    const wait = pause(attempt);
    const patience = started + PATIENCE_MS - Date.now();
    if (wait === Infinity || patience <= 0) {
      answered.add(false);
      return;
    }
    sleep(Math.min(wait, patience) / 1000);
  }
}
