// Live chats and batch jobs compete for one provider.
import http from 'k6/http';
import { Rate, Trend } from 'k6/metrics';

const metrics = {};
for (const kind of ['interactive', 'batch']) {
  metrics[kind] = { answered: new Rate(`${kind}_answered`), ttft: new Trend(`${kind}_ttft_ms`, true) };
}

const users = (kind, rate) => ({
  executor: 'constant-arrival-rate',
  rate: Number(rate),
  timeUnit: '1s',
  duration: '30s',
  preAllocatedVUs: 600,
  gracefulStop: '12s',
  env: { KIND: kind },
});

export const options = {
  scenarios: {
    live: users('interactive', __ENV.LIVE_RATE),
    batch: users('batch', __ENV.BATCH_RATE),
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
};

const body = JSON.stringify({ model: 'demo', stream: true, messages: [] });

export default function () {
  const res = http.post(`${__ENV.TARGET}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json', 'x-gateway-priority': __ENV.KIND },
    timeout: '30s',
  });
  const ok = res.status === 200 && res.body.endsWith('[DONE]\n\n');
  metrics[__ENV.KIND].answered.add(ok);
  if (ok) metrics[__ENV.KIND].ttft.add(res.timings.waiting);
}
