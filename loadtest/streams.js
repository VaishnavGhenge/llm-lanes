import http from 'k6/http';
import { check } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const TARGET = __ENV.TARGET || 'http://127.0.0.1:9000';
const STREAMS = Number(__ENV.STREAMS || 100);
const ttft = new Trend('ttft_ms', true);
const completed = new Rate('completed');

export const options = {
  scenarios: {
    streams: {
      executor: 'ramping-vus',
      // Ramping avoids overflowing the listen queue (128 on macOS) with one burst of connections.
      stages: [
        { target: STREAMS, duration: __ENV.RAMP || '4s' },
        { target: STREAMS, duration: __ENV.HOLD || '7s' },
      ],
      gracefulStop: '15s',
    },
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
};

const body = JSON.stringify({
  model: 'demo',
  stream: true,
  messages: [{ role: 'user', content: 'hi' }],
});

export default function () {
  const res = http.post(`${TARGET}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json' },
    timeout: '30s',
  });
  ttft.add(res.timings.waiting);
  completed.add(check(res, { 'stream finished': (r) => r.status === 200 && r.body.endsWith('[DONE]\n\n') }));
}
