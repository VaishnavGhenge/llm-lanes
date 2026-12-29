import asyncio

import pytest

from gateway.config import Limit, Queue
from gateway.lanes import Lane, QueueFull, Ticket
from gateway.places import WINDOW_MARGIN_SECONDS, LocalPlaces, Priority
from tests.conftest import FakeProvider, fail, ok

LIVE, BATCH = Priority.INTERACTIVE, Priority.BATCH
A = {"provider": "a", "model": "big"}


async def full_lane(requests: int, per_seconds: float = 0.05, **queue) -> Lane:
    queue = Queue(**queue)
    limit = Limit(requests=requests, per_seconds=per_seconds)
    lane = Lane(LocalPlaces(limit, queue.batch_share), queue)
    while await lane.take(LIVE):
        pass
    return lane


async def order_served(lane: Lane, priorities: list[Priority]) -> list[int]:
    served: list[int] = []
    tickets = []
    for i, priority in enumerate(priorities):
        ticket = Ticket(priority)
        ticket.granted = asyncio.get_running_loop().create_future()
        ticket.granted.add_done_callback(lambda _, i=i: served.append(i))
        tickets.append(ticket)
        lane.join(ticket)
    await asyncio.wait_for(asyncio.gather(*(t.granted for t in tickets)), 5)
    await asyncio.sleep(0)
    return served


async def test_live_requests_go_first_and_each_class_keeps_its_order():
    lane = await full_lane(1, batch_share=0)
    assert await order_served(lane, [BATCH, BATCH, LIVE, LIVE]) == [2, 3, 0, 1]


async def test_batch_gets_its_share_while_live_requests_wait():
    served = await order_served(await full_lane(5, batch_share=0.25), [BATCH] * 5 + [LIVE] * 15)
    assert served[:16].count(0) + sum(i in served[:16] for i in range(1, 5)) == 4


async def test_never_sends_more_than_the_limit():
    lane = await full_lane(3, per_seconds=0.2)
    assert not await lane.take(LIVE)
    assert 0.2 < lane.room_in() <= 0.2 + WINDOW_MARGIN_SECONDS
    await asyncio.sleep(0.22)
    assert not await lane.take(LIVE), "reused a place before the provider could have freed it"
    await asyncio.sleep(WINDOW_MARGIN_SECONDS)
    assert [await lane.take(LIVE) for _ in range(4)] == [True, True, True, False]


async def test_a_full_queue_refuses_instead_of_growing():
    lane = await full_lane(1, per_seconds=60, max_waiting=1)
    lane.join(Ticket(LIVE, asyncio.get_running_loop().create_future()))
    with pytest.raises(QueueFull):
        lane.join(Ticket(LIVE, asyncio.get_running_loop().create_future()))
    lane.join(Ticket(BATCH, asyncio.get_running_loop().create_future()))


async def test_a_returned_place_goes_to_the_next_in_line():
    lane = await full_lane(1, per_seconds=60)
    ticket = Ticket(LIVE, asyncio.get_running_loop().create_future())
    lane.join(ticket)
    await asyncio.sleep(0.01)
    assert not ticket.granted.done()
    await lane.give_back()
    await asyncio.wait_for(ticket.granted, 1)


async def test_known_limits_avoid_refusals_and_use_the_backup(ask):
    a, b = FakeProvider(ok()), FakeProvider(ok())
    limits = {"a": {"big": {"requests": 2, "per_seconds": 60}}}
    send = await ask({"a": a, "b": b}, [A, {"provider": "b", "model": "big"}], limits=limits)
    providers = [(await send())[0].headers["x-gateway-provider"] for _ in range(3)]
    assert providers == ["a", "a", "b"]


async def test_batch_may_wait_longer_than_live_requests(ask):
    limits = {"a": {"big": {"requests": 1, "per_seconds": 0.6}}}
    send = await ask(
        {"a": FakeProvider(ok())}, [A], limits=limits, max_wait_ms=100, batch_max_wait_ms=3000
    )
    await send()
    (live, _), (batch, _) = await asyncio.gather(send(), send(priority="batch"))
    assert (live.status, batch.status) == (503, 200)
    assert int(batch.headers["x-gateway-queued-ms"]) > 300


async def test_a_refused_request_keeps_its_place(ask):
    a = FakeProvider(fail(429, "1"), ok())
    send = await ask({"a": a}, [A], max_wait_ms=2500)
    response, _ = await send()
    assert response.headers["x-gateway-attempts"] == "a=429,a=200"


async def test_an_unknown_priority_is_refused(ask):
    send = await ask({"a": FakeProvider(ok())}, [A])
    assert (await send(priority="urgent"))[0].status == 400


async def test_a_lane_without_a_limit_remembers_nothing():
    places = LocalPlaces(None)
    for _ in range(100):
        assert await places.claim(1, LIVE, False) == (1, 0)
    assert len(places._sent) == 0


async def test_a_short_rest_never_cuts_a_longer_one():
    lane = Lane(LocalPlaces(None), Queue())
    await lane.rest(60)
    await lane.rest(1)
    assert lane.room_in() > 50
