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
docker compose up -d redis                                      # for several gateways, and tests
./loadtest/replicas.sh                                          # stage 3 experiment
docker compose up -d postgres kafka                             # for cost records, and tests
./loadtest/records.sh                                           # stage 4 experiment
./loadtest/restart.sh                                           # stage 5: restart one gateway
./loadtest/rollout.sh                                           # stage 5: update two, needs kind and kubectl
```

`gateway.example.yaml` shows OpenAI, OpenRouter and a local Ollama model as the last fallback.
Only the simulated providers have been tested so far.

## Who spent what

Set `prices` and `records` in the config (see `gateway.example.yaml`), and send `x-gateway-user` with
each request. With `to: kafka`, also run the billing service.

```bash
export DATABASE_URL=postgresql://llm_lanes@127.0.0.1:5499/llm_lanes KAFKA_SERVERS=127.0.0.1:9392
uv run python -m billing            # moves records from Kafka to PostgreSQL
uv run python -m billing.report     # prints tokens and cost per user and model
```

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

With more live chats than places, a fair line makes almost all of them wait close to 3 seconds.

## Stage 3: two gateways share one limit

The same provider and the busy load from stage 2 (30 live chats and 40 batch jobs a second for 30
seconds). One run per row, except the second, which shows the range of 8 runs.

| Gateways | Live answered | Live first token p50 | Batch answered | Refused |
|---|---|---|---|---|
| One | 100% | 435 ms | 71.5% | 0 |
| Two, each using the full limit | 90 to 98% | 1,314 to 1,474 ms | 56 to 64% | 1,505 to 1,625 |
| Two, half the limit each, even traffic | 100% | 475 ms | 71.5% | 0 |
| Two, half the limit each, 80/20 traffic | 95.2% | 2,348 ms | 38.1% | 0 |
| Two, one count in Redis, even traffic | 100% | 347 ms | 70.4% | 0 |
| Two, one count in Redis, 80/20 traffic | 100% | 344 ms | 66.9% | 0 |
| Two, one count in Redis, live on one and batch on the other | 100% | 347 ms | 71.4% | 0 |
| Two, Redis stopped halfway | 100% | 716 ms | 64.9% | 91 |

One more run of the second row answered only 13% of live chats. The cause is not known yet.

What this shows:

1. Splitting the limit is enough while traffic is even. At 80/20 it wastes a quarter of the capacity.
2. Sharing a count is not enough. A gateway with only batch jobs took places while people waited at
   the other one, and only 83 to 87% of live chats were answered. Batch now leaves new places alone
   for 20 ms, so live chats on any gateway go first.
3. When Redis stops, each gateway falls back to its own share of the limit and keeps answering.

Known limits: a live chat waits its turn only within its own gateway, and all of this ran on one
machine. With real network delay between gateways and Redis, 20 ms may be too short.

## Stage 4: a record of what every answer cost

60 answers a second for 16 seconds. "Direct" writes a row at the end of each answer. "Memory" keeps
records in a list and writes them to PostgreSQL in groups. "Kafka" sends that list to Kafka, and a
billing service writes it to PostgreSQL. Missing means the provider finished the answer, but it is not
in the books. Two runs.

| Trouble | Way | Whole answer p99 | Finished | Missing |
|---|---|---|---|---|
| None | No records | 1,114 ms | 961 to 962 | n/a |
| None | Direct | 1,116 ms | 961 to 962 | 0 |
| None | Memory | 1,112 to 1,113 ms | 962 | 0 |
| None | Kafka | 1,115 to 1,116 ms | 961 to 962 | 0 |
| Table locked for 8 s | Direct | 8,792 to 8,799 ms | 961 to 962 | 10 |
| Table locked for 8 s | Memory | 1,113 to 1,126 ms | 961 to 962 | 0 |
| Table locked for 8 s | Kafka | 1,113 ms | 962 | 0 |
| Table locked, gateway killed | Direct | 2,567 to 2,612 ms | 873 to 875 | 297 to 298 |
| Table locked, gateway killed | Memory | 1,113 to 1,122 ms | 871 to 874 | 297 |
| Table locked, gateway killed | Kafka | 1,113 ms | 875 to 878 | 0 to 1 |
| Billing killed 3 times | Kafka | 1,111 to 1,112 ms | 961 | 0 |
| Kafka stopped for 8 s | Kafka | 1,113 to 1,114 ms | 962 | 0 |

What this shows:

1. With a healthy database, all three are equally fast. Speed is not a reason to add Kafka.
2. A list in memory is enough when only the database is in trouble.
3. Kafka is worth it when the gateway may crash during that trouble. Then memory lost a third of the
   records.
4. A crashed billing service loses nothing and counts nothing twice, but the next one starts after about
   10 seconds. With the client's default of 45 seconds the records looked lost at first.
5. The first Kafka client, aiokafka 0.15.0, used 57% of a CPU core while Kafka restarted, because it
   retried without a pause. confluent-kafka used none.

Known limits: answers that were still streaming when the gateway crashed (66 in each run) are never
written down. When someone leaves halfway, the record says so, but its cost is unknown. Kafka ran as
one broker, so there was one copy of the data, and a power cut could lose the newest records.

## Stage 5: updating without turning people away

**One gateway**, restarted while 60 people a second ask questions for 20 seconds. Answers take 4.3
seconds. Two runs.

| Restart | Answered | Cut off | Turned away |
|---|---|---|---|
| None | 100% | 0 | 0 |
| Crash | 76.8% | 259 to 260 | 19 to 20 |
| Polite (`SIGTERM`) | 76.2 to 76.4% | 0 | 284 to 286 |

**Two gateways in Kubernetes**, updated one at a time with `deploy/gateway.yaml`. The first three rows
have 960 people and 4.3 second answers. The last two have 20 people and 40 second answers.
Everyone asks from inside the cluster. Three runs.

| Setup | Answered | Cut off | Turned away |
|---|---|---|---|
| Kubernetes defaults | 93.6 to 96.6% | 0 | 33 to 61 |
| With a readiness check | 97.0 to 98.5% | 0 | 14 to 29 |
| Also keep the door open for 5 s | 100% | 0 | 0 |
| Long answers, default 30 s to finish | 0% | 20 | 0 |
| Long answers, 120 s to finish | 100% | 0 | 0 |

What this shows:

1. A polite restart of a single gateway hurts as many people as a crash. The door stays closed until the
   last answer is finished.
2. A second gateway is not enough. The old one closes its door at once, and Kubernetes keeps sending
   people there for up to about 0.6 seconds. Most of them get "connection refused".
3. A readiness check helps, but is not enough. It guards the start of a new gateway, not the end of an old
   one. Asking from outside the cluster, we saw no difference between the first two rows.
4. Keeping the door open for 5 seconds after the stop signal does fix it.
5. Kubernetes kills a gateway 30 seconds after the stop signal by default, and every longer answer with it.

Known limits: the cluster is one machine, so losing a machine is not tested. The provider was never full,
so we don't know what a restart does to the count of places. A network slower than ours may need more than
5 seconds.

## License

MIT
