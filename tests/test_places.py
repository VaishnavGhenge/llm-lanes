import asyncio
import os
import uuid

import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from gateway.config import Limit, Queue
from gateway.lanes import Lane, Ticket
from gateway.places import WINDOW_MARGIN_SECONDS, Priority, SharedPlaces

LIVE, BATCH = Priority.INTERACTIVE, Priority.BATCH
REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://127.0.0.1:6399")


@pytest.fixture
async def redis():
    async with Redis.from_url(REDIS_URL, socket_connect_timeout=0.5) as client:
        try:
            await client.ping()
        except RedisError:
            pytest.skip("needs Redis: docker compose up -d redis")
        yield client


def two_gateways(
    redis: Redis, requests: int, per_seconds: float = 60, share: float = 0
) -> list[SharedPlaces]:
    limit, name = Limit(requests=requests, per_seconds=per_seconds), uuid.uuid4().hex
    return [SharedPlaces(redis, name, limit, gateways=2, batch_share=share) for _ in range(2)]


async def test_gateways_never_go_over_the_limit_together(redis):
    first, second = two_gateways(redis, requests=100)
    claims = await asyncio.gather(*(g.claim(3, LIVE, False) for g in [first, second] * 40))
    assert sum(granted for granted, _ in claims) == 100


async def test_one_gateway_can_use_what_the_other_leaves(redis):
    first, second = two_gateways(redis, requests=10)
    assert (await first.claim(1, LIVE, False))[0] == 1
    assert (await second.claim(20, LIVE, False))[0] == 9


async def test_places_open_again_after_the_window(redis):
    first, second = two_gateways(redis, requests=2, per_seconds=0.2)
    await first.claim(2, LIVE, False)
    granted, opens_in = await second.claim(1, LIVE, False)
    assert granted == 0
    assert 0.2 < opens_in <= 0.2 + WINDOW_MARGIN_SECONDS
    await asyncio.sleep(opens_in + 0.01)
    assert (await second.claim(1, LIVE, False))[0] == 1


async def test_a_returned_place_can_be_used_by_the_other_gateway(redis):
    first, second = two_gateways(redis, requests=1)
    await first.claim(1, LIVE, False)
    await first.give_back(1)
    assert (await second.claim(1, LIVE, False))[0] == 1


async def test_a_refusal_seen_by_one_gateway_stops_the_other(redis):
    first, second = two_gateways(redis, requests=10)
    await first.rest(5)
    await first.rest(1)
    granted, opens_in = await second.claim(1, LIVE, False)
    assert granted == 0
    assert 4 < opens_in <= 5


async def test_without_redis_each_gateway_keeps_to_its_share():
    async with Redis.from_url("redis://127.0.0.1:1", socket_connect_timeout=0.2) as nowhere:
        first, second = two_gateways(nowhere, requests=10)
        assert [(await g.claim(10, LIVE, False))[0] for g in (first, second)] == [5, 5]


async def test_live_places_on_one_gateway_earn_places_for_batch_on_the_other(redis):
    live, batch = two_gateways(redis, requests=100, share=0.1)
    assert (await batch.claim(5, BATCH, False))[0] == 0
    await live.claim(18, LIVE, False)
    assert (await batch.claim(5, BATCH, False))[0] == 2
    assert (await batch.claim(5, BATCH, False))[0] == 0
    assert (await batch.claim(5, BATCH, True))[0] == 5


async def test_live_chats_go_before_batch_jobs_of_another_gateway(redis):
    first, second = (Lane(p, Queue()) for p in two_gateways(redis, requests=5, per_seconds=0.3))
    while await first.take(LIVE):
        pass
    batch, live = [Ticket(BATCH) for _ in range(5)], [Ticket(LIVE) for _ in range(5)]
    served = []
    for lane, tickets, kind in ((second, batch, "batch"), (first, live, "live")):
        for ticket in tickets:
            ticket.granted = asyncio.get_running_loop().create_future()
            ticket.granted.add_done_callback(lambda _, kind=kind: served.append(kind))
            lane.join(ticket)
        await asyncio.sleep(0.05)
    await asyncio.wait_for(asyncio.gather(*(t.granted for t in batch + live)), 5)
    await asyncio.sleep(0)
    assert served == ["live"] * 5 + ["batch"] * 5
