"""What one answer cost, and what the app gets to see of it."""

import asyncio

import orjson
import pytest
from fastapi.responses import JSONResponse, StreamingResponse

from gateway.app import create_app
from gateway.config import Config
from tests.conftest import FakeProvider, serve

COUNTS = {"prompt_tokens": 1000, "completion_tokens": 200}
WORD = b'data: {"choices":[{"delta":{"content":"hi"}}],"usage":null}\n\n'
USAGE = b'data: {"choices":[],"usage":' + orjson.dumps(COUNTS) + b"}\n\n"
DONE = b"data: [DONE]\n\n"
PRICE = {"input_per_million": 2.5, "output_per_million": 10}


class Notebook:
    def __init__(self) -> None:
        self.records = []

    async def add(self, record) -> None:
        self.records.append(record)

    async def close(self) -> None:
        pass


def streams(*chunks: bytes, pause: float = 0):
    async def reply():
        async def body():
            for chunk in chunks:
                yield chunk
                await asyncio.sleep(pause)

        return StreamingResponse(body(), media_type="text/event-stream")

    return reply


@pytest.fixture
async def call(client):
    async def send(provider, body, headers=None, prices=None, read=True):
        notebook = Notebook()
        async with serve(provider.app) as url:
            config = Config(
                providers={"p": {"base_url": f"{url}/v1", "prices": prices or {}}},
                routes={"demo": {"try": [{"provider": "p", "model": "big"}], "max_wait_ms": 0}},
            )
            async with serve(create_app(config, open_books=lambda _: notebook)) as gateway:
                url = f"{gateway}/v1/chat/completions"
                response = await client.post(url, json={"model": "demo", **body}, headers=headers)
                if read:
                    answer = await response.read()
                else:
                    answer = await response.content.readany()
                    response.close()
                    await asyncio.sleep(0.5)
        return answer, notebook.records

    return send


async def test_a_streamed_answer_is_written_down_with_its_cost(call):
    provider = FakeProvider(streams(WORD, USAGE, DONE))
    _, [record] = await call(
        provider, {"stream": True}, {"x-gateway-user": "asha"}, prices={"big": PRICE}
    )
    assert (record.user_name, record.route, record.provider, record.model) == (
        "asha",
        "demo",
        "p",
        "big",
    )
    assert (record.input_tokens, record.output_tokens) == (1000, 200)
    assert str(record.cost_usd) == "0.0045"
    assert record.complete


async def test_token_counts_are_asked_for_but_hidden_from_an_app_that_did_not_ask(call):
    provider = FakeProvider(streams(WORD, USAGE, DONE))
    answer, _ = await call(provider, {"stream": True})
    assert provider.requests[0]["stream_options"] == {"include_usage": True}
    assert WORD in answer and DONE in answer
    assert b"prompt_tokens" not in answer


async def test_an_app_that_asked_for_token_counts_gets_the_answer_unchanged(call):
    provider = FakeProvider(streams(WORD, USAGE, DONE))
    body = {"stream": True, "stream_options": {"include_usage": True}}
    answer, _ = await call(provider, body)
    assert answer == WORD + USAGE + DONE


async def test_counts_are_found_when_the_network_cuts_them_in_half(call):
    provider = FakeProvider(streams(WORD, USAGE[:30], USAGE[30:], DONE, pause=0.05))
    answer, [record] = await call(provider, {"stream": True})
    assert record.output_tokens == 200
    assert b"prompt_tokens" not in answer


async def test_an_answer_in_one_piece_is_written_down_too(call):
    async def reply():
        return JSONResponse({"choices": [{"message": {"content": "hi"}}], "usage": COUNTS})

    answer, [record] = await call(FakeProvider(reply), {}, prices={"big": PRICE})
    assert orjson.loads(answer)["usage"] == COUNTS
    assert str(record.cost_usd) == "0.0045"


async def test_an_app_that_leaves_halfway_is_written_down_without_a_cost(call):
    provider = FakeProvider(streams(*[WORD] * 40, USAGE, DONE, pause=0.05))
    _, [record] = await call(provider, {"stream": True}, prices={"big": PRICE}, read=False)
    assert not record.complete
    assert record.cost_usd is None


async def test_no_price_means_no_cost_instead_of_free(call):
    _, [record] = await call(FakeProvider(streams(WORD, USAGE, DONE)), {"stream": True})
    assert record.output_tokens == 200
    assert record.cost_usd is None


async def test_malformed_options_are_left_for_the_provider_to_refuse(call):
    provider = FakeProvider(streams(WORD, DONE))
    answer, _ = await call(provider, {"stream": True, "stream_options": "yes"})
    assert provider.requests[0]["stream_options"] == "yes"
    assert answer == WORD + DONE
