# llm-lanes

A self-hosted, OpenAI-compatible LLM gateway that keeps apps working when AI providers are full, under
rules you control. Built in stages to learn how systems behave under load and failure.

The rule: nothing gets added until a measurement shows what it fixes.

## Run it

```bash
uv sync
uv run uvicorn simprovider.app:app --port 9001 --workers 4      # fake provider A
uv run uvicorn simprovider.app:app --port 9002 --workers 4      # fake provider B
uv run uvicorn --factory gateway.app:create_app --port 9000     # gateway, reads gateway.yaml
curl -N localhost:9000/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"demo","stream":true,"messages":[{"role":"user","content":"hi"}]}'
uv run pytest
STREAMS=1000 k6 run loadtest/streams.js
./loadtest/compare.sh                                           # stage 1 experiment
```

`gateway.example.yaml` shows OpenAI, OpenRouter and a local Ollama model as the last fallback.
Only the simulated providers have been tested so far.

## Stage 0: one gateway process, one provider

Apple M4, everything on one machine, simulated provider (300 ms to first token, 50 chunks at 40 ms).
One run per row, streams ramped up over 4 seconds.

| Path | Streams | First token p50 | First token p99 | Failed | Gateway CPU |
|---|---|---|---|---|---|
| Direct to provider | 1,000 | 301 ms | 307 ms | 0 | n/a |
| Through gateway | 500 | 303 ms | 315 ms | 0 | 25% |
| Through gateway | 1,000 | 303 ms | 385 ms | 0 | 33% |
| Through gateway | 2,000 | 315 ms | 514 ms | 0 | 63% |

What broke:

1. Opening 1,000 connections at the same instant failed 25,123 requests with connection resets.
   Ramping the same load over 4 seconds failed none. macOS queues 128 new connections per socket.
2. Killing the only provider 6 seconds into a run failed every request after it.

## Stage 1: a full provider

Provider A accepts 50 requests a second and gets 100 for 8 seconds. Extra calls receive a 429 with
`Retry-After`. Users give up after 3 seconds. Provider B, used only by the last row, accepts 75.

| Policy | Answered, refused calls count | Calls to A | Answered, refused calls are free | Calls to A |
|---|---|---|---|---|
| No retry | 12.5% | 801 | 49.9% | 801 |
| Retry immediately | 12.5% | 41,295 | 67.7% | 27,220 |
| Exponential backoff | 12.5% | 4,478 | 68.7% | 3,414 |
| Gateway, waiting only | 60.7% | 656 | 57.1% | 814 |
| Gateway with a fallback | 100% | 368 | 100% | 423 |

"Refused calls count" uses a strict sliding window, which is the worst case for retrying.
The backoff row was measured again after fixing its client, which gave up before its 3 seconds were
over. It read 63.4% before.

What this shows:

1. Only extra capacity answers everyone. Retrying decides who waits, not how many can be served.
2. When refused calls use up the limit, both client retry policies do no better than giving up.
3. When refused calls are free, waiting for the full `Retry-After` is worse than retrying, because
   the gateway stays away while room opens up. It makes 33 times fewer calls than hammering.

Known limits: resting providers are remembered per process, and waiting requests wake in no order.

## License

MIT
