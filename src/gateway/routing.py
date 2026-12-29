"""Decide which provider answers a request, and what to do when one is full."""

import asyncio
import logging
import os
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

import aiohttp
import orjson
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from gateway.config import Config, Route, Target
from gateway.lanes import Lane, QueueFull, Ticket
from gateway.places import LocalPlaces, Places, Priority, SharedPlaces

logger = logging.getLogger(__name__)

ACCOUNT_ERRORS = {401, 402, 403}
CAPACITY_ERRORS = {408, 429, 500, 502, 503, 504, 529}

DEFAULT_REST_SECONDS = 1.0
ACCOUNT_REST_SECONDS = 60.0
MIN_REST_SECONDS = 0.2
REDIS_TIMEOUT_SECONDS = 0.25


@dataclass
class Answer:
    target: Target
    response: aiohttp.ClientResponse
    first_chunk: bytes
    attempts: list[str]
    queued_seconds: float


@dataclass
class NoCapacity(Exception):
    retry_after: float
    attempts: list[str] = field(default_factory=list)


class ClientGone(Exception):
    pass


def rest_seconds(status: int, retry_after: str | None) -> float:
    if status in ACCOUNT_ERRORS:
        return ACCOUNT_REST_SECONDS
    if retry_after and retry_after.isdecimal():
        return max(float(retry_after), MIN_REST_SECONDS)
    return DEFAULT_REST_SECONDS


class Router:
    def __init__(self, config: Config, http: aiohttp.ClientSession) -> None:
        self._config = config
        self._http = http
        self._lanes: dict[tuple[str, str], Lane] = {}
        self._redis = None
        if config.shared:
            self._redis = Redis.from_url(
                os.environ[config.shared.redis_url_env],
                socket_timeout=REDIS_TIMEOUT_SECONDS,
                socket_connect_timeout=REDIS_TIMEOUT_SECONDS,
                retry=Retry(NoBackoff(), 0),
            )

    async def close(self) -> None:
        for lane in self._lanes.values():
            lane.close()
        if self._redis:
            await self._redis.aclose()

    def _places(self, target: Target) -> Places:
        limit = self._config.providers[target.provider].limits.get(target.model)
        share = self._config.queue.batch_share
        if limit is None or self._redis is None:
            return LocalPlaces(limit, share)
        name = f"{target.provider}/{target.model}"
        return SharedPlaces(self._redis, name, limit, self._config.shared.gateways, share)

    def _lane(self, target: Target) -> Lane:
        key = (target.provider, target.model)
        if key not in self._lanes:
            self._lanes[key] = Lane(self._places(target), self._config.queue)
        return self._lanes[key]

    async def dispatch(
        self,
        route: Route,
        payload: dict,
        priority: Priority,
        client_gone: Callable[[], Awaitable[bool]],
    ) -> Answer:
        batch = priority is Priority.BATCH
        max_wait_ms = route.batch_max_wait_ms if batch else route.max_wait_ms
        deadline = time.monotonic() + max_wait_ms / 1000
        ticket = Ticket(priority)
        attempts: list[str] = []
        queued = 0.0
        for tier in route.tiers:
            while True:
                asked = time.monotonic()
                target = await self._place(tier, ticket, deadline)
                queued += time.monotonic() - asked
                if target is None:
                    break
                if queued > 0.01 and await client_gone():
                    await self._lane(target).give_back()
                    raise ClientGone
                opened = await self._attempt(route, target, payload, attempts)
                if opened:
                    return Answer(target, *opened, attempts, queued)
        raise NoCapacity(min(self._lane(t).room_in() for t in route.targets), attempts)

    async def _place(self, tier: list[Target], ticket: Ticket, deadline: float) -> Target | None:
        """Take a place with one of these targets, queueing until the deadline if needed."""
        for target in tier:
            if await self._lane(target).take(ticket.priority):
                return target

        patience = deadline - time.monotonic()
        lanes = {self._lane(target): target for target in tier}
        if min(lane.room_in() for lane in lanes) > patience:
            return None

        ticket.granted = asyncio.get_running_loop().create_future()
        try:
            for lane in lanes:
                lane.join(ticket)
            await asyncio.wait([ticket.granted], timeout=patience)
            return lanes[ticket.granted.result()] if ticket.granted.done() else None
        except QueueFull:
            return None
        finally:
            for lane in lanes:
                lane.leave(ticket)

    async def _attempt(
        self, route: Route, target: Target, payload: dict, attempts: list[str]
    ) -> tuple[aiohttp.ClientResponse, bytes] | None:
        lane = self._lane(target)
        try:
            async with asyncio.timeout(route.first_token_timeout_ms / 1000):
                response, first_chunk = await self._open(target, payload)
        except (aiohttp.ClientError, TimeoutError) as error:
            attempts.append(f"{target.provider}={type(error).__name__}")
            await lane.rest(DEFAULT_REST_SECONDS)
            return None

        attempts.append(f"{target.provider}={response.status}")
        if response.status not in ACCOUNT_ERRORS | CAPACITY_ERRORS:
            return response, first_chunk

        response.close()
        if response.status in ACCOUNT_ERRORS:
            logger.error("provider %s refused our account: %s", target.provider, response.status)
        await lane.rest(rest_seconds(response.status, response.headers.get("Retry-After")))
        return None

    async def _open(self, target: Target, payload: dict) -> tuple[aiohttp.ClientResponse, bytes]:
        provider = self._config.providers[target.provider]
        response = await self._http.post(
            f"{provider.base_url}/chat/completions",
            data=orjson.dumps({**payload, "model": target.model}),
            headers=provider.headers(),
        )
        try:
            return response, await response.content.readany()
        except BaseException:
            response.close()
            raise
