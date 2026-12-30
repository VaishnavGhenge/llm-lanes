import asyncio
import json

import aiohttp

from demo.server import REPLY, Controls, Experiment, guide


async def test_both_sides_get_the_same_traffic_and_the_gateway_is_never_refused():
    controls = Controls(live=40, batch=40, limit=20)
    async with aiohttp.ClientSession() as http, Experiment(controls, http) as experiment:
        await asyncio.sleep(2.5)
        frame = json.loads(experiment.frame().removeprefix(b"data: "))
    assert experiment.providers["alone"].stats["rejected"] > 0
    assert experiment.providers["a"].stats["rejected"] == 0
    assert frame["gateway"]["jobs"] and frame["alone"]["jobs"]


async def test_a_chat_message_is_answered_through_the_gateway_word_by_word():
    async with aiohttp.ClientSession() as http, Experiment(Controls(), http) as experiment:
        await asyncio.sleep(0.5)
        events = [json.loads(line) async for line in experiment.chat("hello")]
    assert events[0]["kind"] == "sent"
    gateway = [event for event in events[1:] if event["side"] == "gateway"]
    assert [event["kind"] for event in gateway] == ["answering", *["word"] * len(REPLY), "end"]
    assert "".join(event["text"] for event in gateway[1:-1]).split() == REPLY


async def test_the_guide_finds_all_the_code_it_explains():
    page = (await guide()).body.decode()
    assert "def _serve" in page
    assert "terminationGracePeriodSeconds" in page
    assert "{{" not in page
