"""Decide which provider answers a request, and what to do when one is full."""

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

import aiohttp
import orjson

from gateway.config import Config, Route, Target

logger = logging.getLogger(__name__)

ACCOUNT_ERRORS = {401, 402, 403}
CAPACITY_ERRORS = {408, 429, 500, 502, 503, 504, 529}

DEFAULT_REST_SECONDS = 1.0
ACCOUNT_REST_SECONDS = 60.0
MIN_REST_SECONDS = 0.2
WAKE_JITTER_SECONDS = 0.25


@dataclass
class Answer:
    target: Target
    response: aiohttp.ClientResponse
    first_chunk: bytes
    attempts: list[str]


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
        self._rest_until: dict[tuple[str, str], float] = {}

    def resting_for(self, target: Target) -> float:
        until = self._rest_until.get((target.provider, target.model), 0.0)
        return max(0.0, until - time.monotonic())

    def _rest(self, target: Target, seconds: float) -> None:
        self._rest_until[(target.provider, target.model)] = time.monotonic() + seconds

    async def dispatch(
        self, route: Route, payload: dict, client_gone: Callable[[], Awaitable[bool]]
    ) -> Answer:
        deadline = time.monotonic() + route.max_wait_ms / 1000
        attempts: list[str] = []
        for tier in route.tiers:
            while True:
                for target in tier:
                    if self.resting_for(target) > 0:
                        continue
                    answer = await self._attempt(route, target, payload, attempts)
                    if answer:
                        return answer
                wait = min(self.resting_for(t) for t in tier)
                wait += random.uniform(0, WAKE_JITTER_SECONDS)
                if time.monotonic() + wait > deadline:
                    break
                await asyncio.sleep(wait)
                if await client_gone():
                    raise ClientGone
        raise NoCapacity(min(self.resting_for(t) for t in route.targets), attempts)

    async def _attempt(
        self, route: Route, target: Target, payload: dict, attempts: list[str]
    ) -> Answer | None:
        try:
            async with asyncio.timeout(route.first_token_timeout_ms / 1000):
                response, first_chunk = await self._open(target, payload)
        except (aiohttp.ClientError, TimeoutError) as error:
            attempts.append(f"{target.provider}={type(error).__name__}")
            self._rest(target, DEFAULT_REST_SECONDS)
            return None

        attempts.append(f"{target.provider}={response.status}")
        if response.status not in ACCOUNT_ERRORS | CAPACITY_ERRORS:
            return Answer(target, response, first_chunk, attempts)

        response.close()
        if response.status in ACCOUNT_ERRORS:
            logger.error("provider %s refused our account: %s", target.provider, response.status)
        self._rest(target, rest_seconds(response.status, response.headers.get("Retry-After")))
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
