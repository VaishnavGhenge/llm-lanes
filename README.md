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
./loadtest/priorities.sh                                        # stage 2 experiment
```

`gateway.example.yaml` shows OpenAI, OpenRouter and a local Ollama model as the last fallback.
Only the simulated providers have been tested so far.

## Watch it

```bash
uv run python -m demo      # then open http://127.0.0.1:8080
```

The page sends the same traffic two ways, with and without the gateway, against a provider that is
full. Send a chat message to see what one user in that crowd gets. Everything runs on your machine
and the answers are simulated. The second page, "How it works", explains the design and shows the code
behind each step.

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

## Stage 2: live chats and batch jobs share a provider

The provider accepts 50 requests a second for 30 seconds. Live chats give up after 3 seconds, batch
jobs after 8. One run per row. "Refused" counts calls the provider turned away.

30 live chats and 40 batch jobs a second:

| Policy | Live answered | Live first token p50 | Batch answered | Refused |
|---|---|---|---|---|
| Stage 1 gateway | 44.3% | 1,352 ms | 44.0% | 985 |
| Live first, limit not configured | 100% | 1,348 ms | 61.9% | 3,649 |
| Live first, limit configured | 100% | 358 ms | 71.5% | 0 |
| The same, with 10% kept for batch | 100% | 409 ms | 71.5% | 0 |

60 live chats and 10 batch jobs a second:

| Policy | Live answered | Live first token p50 | Batch answered | Refused |
|---|---|---|---|---|
| Stage 1 gateway | 57.1% | 1,386 ms | 56.5% | 695 |
| Live first, limit not configured | 72.3% | 2,481 ms | 66.0% | 2,098 |
| Live first, limit configured | 87.5% | 3,084 ms | 22.6% | 0 |
| The same, with 10% kept for batch | 79.7% | 3,236 ms | 69.0% | 0 |

What this shows:

1. Knowing the limit matters as much as the order. It removed every refused call.
2. Batch jobs still lose when the rush lasts: in a longer run about 40% of them were answered.
3. Keeping 10% for batch costs live chats 8 points when there are too many of them.
4. A place must not be reused the moment it frees up. The provider starts counting when a request
   arrives, slightly after it was sent. Waiting 100 ms longer took refused calls from 138 to 0.

Known limits: every process keeps its own count, so two gateways would go over the limit together.
With more live chats than places, a fair line makes almost all of them wait close to 3 seconds.

## License

MIT
