import time

import pytest

from tests.conftest import FakeProvider, dies_midway, fail, ok, slow

A = {"provider": "a", "model": "big"}
B = {"provider": "b", "model": "vendor/big"}
OTHER = {"provider": "b", "model": "small", "different_model": True}


@pytest.mark.parametrize("status", [402, 429, 503, 529])
async def test_a_full_provider_is_skipped_and_then_rested(ask, status):
    a, b = FakeProvider(fail(status, "5")), FakeProvider(ok())
    send = await ask({"a": a, "b": b}, [A, B])
    response, body = await send()
    assert (response.status, body) == (200, "data: hello\n\ndata: [DONE]\n\n")
    assert response.headers["x-gateway-provider"] == "b"
    assert response.headers["x-gateway-attempts"] == f"a={status},b=200"
    assert b.requests[0]["model"] == "vendor/big"
    await send()
    assert (len(a.requests), len(b.requests)) == (1, 2)


async def test_waits_for_retry_after_when_it_fits(ask):
    a = FakeProvider(fail(429, "1"), ok())
    send = await ask({"a": a}, [A], max_wait_ms=2000)
    started = time.monotonic()
    response, _ = await send()
    assert response.status == 200
    assert 1.0 <= time.monotonic() - started < 1.6


async def test_waits_for_its_own_model_before_using_a_different_one(ask):
    a, b = FakeProvider(fail(429, "1"), ok()), FakeProvider(ok("small"))
    send = await ask({"a": a, "b": b}, [A, OTHER], max_wait_ms=2000)
    response, _ = await send()
    assert response.headers["x-gateway-different-model"] == "false"
    assert b.requests == []


async def test_uses_a_different_model_when_the_wait_is_too_long(ask):
    a, b = FakeProvider(fail(429, "30")), FakeProvider(ok("small"))
    send = await ask({"a": a, "b": b}, [A, OTHER], max_wait_ms=2000)
    started = time.monotonic()
    response, _ = await send()
    assert response.headers["x-gateway-different-model"] == "true"
    assert time.monotonic() - started < 0.5


async def test_says_when_to_come_back_if_everything_is_full(ask):
    send = await ask({"a": FakeProvider(fail(429, "30"))}, [A], max_wait_ms=100)
    response, _ = await send()
    assert response.status == 503
    assert 28 <= int(response.headers["Retry-After"]) <= 30


async def test_a_bad_request_is_returned_without_trying_others(ask):
    a, b = FakeProvider(fail(400)), FakeProvider(ok())
    response, body = await (await ask({"a": a, "b": b}, [A, B]))()
    assert (response.status, "status 400" in body) == (400, True)
    assert b.requests == []


async def test_a_slow_first_token_moves_on(ask):
    a, b = FakeProvider(slow(5)), FakeProvider(ok())
    send = await ask({"a": a, "b": b}, [A, B], first_token_timeout_ms=200)
    response, _ = await send()
    assert response.headers["x-gateway-attempts"] == "a=TimeoutError,b=200"


async def test_a_half_finished_answer_is_never_continued_elsewhere(ask):
    a, b = FakeProvider(dies_midway()), FakeProvider(ok())
    _, body = await (await ask({"a": a, "b": b}, [A, B]))()
    assert body.startswith("data: half\n\n")
    assert "stream_interrupted" in body and "[DONE]" not in body
    assert b.requests == []


async def test_rejects_requests_it_cannot_route(ask):
    send = await ask({"a": FakeProvider(ok())}, [A])
    assert (await send({"model": "nope"}))[0].status == 404
    assert (await send({"messages": []}))[0].status == 400
    assert (await send([1]))[0].status == 400
