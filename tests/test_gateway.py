import asyncio

import aiohttp

from gateway.app import create_app
from gateway.config import Config
from simprovider.app import Settings, Simulator
from tests.conftest import serve

REQUEST = {"model": "demo", "stream": True, "messages": [{"role": "user", "content": "hi"}]}


def one_provider(url: str) -> Config:
    return Config(
        providers={"sim": {"base_url": f"{url}/v1"}},
        routes={"demo": {"try": [{"provider": "sim", "model": "demo"}], "max_wait_ms": 0}},
    )


async def test_streams_the_provider_answer_unchanged():
    simulator = Simulator(Settings())
    async with (
        aiohttp.ClientSession() as client,
        serve(simulator.app) as sim,
        serve(create_app(one_provider(sim))) as url,
        client.post(f"{url}/v1/chat/completions", json=REQUEST) as response,
    ):
        body = await response.text()
    assert response.status == 200
    assert response.content_type == "text/event-stream"
    assert body.count('"content":"word "') == simulator.settings.chunks
    assert body.endswith("data: [DONE]\n\n")


async def test_client_leaving_stops_the_provider():
    simulator = Simulator(Settings())
    async with (
        aiohttp.ClientSession() as client,
        serve(simulator.app) as sim,
        serve(create_app(one_provider(sim))) as url,
    ):
        response = await client.post(f"{url}/v1/chat/completions", json=REQUEST)
        await response.content.readany()
        assert simulator.stats["active"] == 1
        response.close()
        await asyncio.sleep(0.5)
        assert simulator.stats["active"] == 0
        assert simulator.stats["completed"] == 0


async def test_says_it_is_ready_even_when_the_provider_is_gone():
    async with (
        aiohttp.ClientSession() as client,
        serve(create_app(one_provider("http://127.0.0.1:1"))) as url,
        client.get(f"{url}/healthz") as response,
    ):
        assert response.status == 204
