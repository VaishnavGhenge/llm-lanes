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

// Several gateways can share the traffic. FIRST_SHARE is the part that the first one gets,
// or "by-kind" to send live chats to the first and batch jobs to the second.
const targets = __ENV.TARGET.split(',');
const firstShare = Number(__ENV.FIRST_SHARE || 1 / targets.length);

function pickTarget() {
  if (__ENV.FIRST_SHARE === 'by-kind') return targets[__ENV.KIND === 'batch' ? 1 : 0];
  if (targets.length === 1 || Math.random() < firstShare) return targets[0];
  return targets[1 + Math.floor(Math.random() * (targets.length - 1))];
}

const body = JSON.stringify({ model: 'demo', stream: true, messages: [] });

export default function () {
  const res = http.post(`${pickTarget()}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json', 'x-gateway-priority': __ENV.KIND },
    timeout: '30s',
  });
  const ok = res.status === 200 && res.body.endsWith('[DONE]\n\n');
  metrics[__ENV.KIND].answered.add(ok);
  if (ok) metrics[__ENV.KIND].ttft.add(res.timings.waiting);
}
