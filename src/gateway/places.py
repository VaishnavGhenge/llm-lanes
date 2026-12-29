"""Counts the places a provider has left, in this process or together with other gateways."""

import logging
import math
import time
from collections import deque
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from redis.asyncio import Redis
from redis.exceptions import RedisError

from gateway.config import Limit

logger = logging.getLogger(__name__)

# The provider starts counting when a request arrives, which is later than when we sent it.
# Reusing a place without this margin gets refused.
WINDOW_MARGIN_SECONDS = 0.1
REDIS_RETRY_SECONDS = 1.0


# Batch jobs leave new places alone for this long, so live chats on every gateway can go first.
SHARED_BATCH_DELAY_SECONDS = 0.02
JAR_LIFETIME_MS = 3_600_000


class Priority(StrEnum):
    INTERACTIVE = "interactive"
    BATCH = "batch"


class Places(Protocol):
    batch_delay: float

    async def claim(self, wanted: int, priority: Priority, spare: bool) -> tuple[int, float]:
        """Take up to this many places. Also return the seconds until the next one opens.

        Batch may always take spare places. Otherwise it needs credit from the jar, which every
        live place fills a little, so that batch gets its share even when live chats never stop.
        """

    async def give_back(self, count: int) -> None: ...

    async def rest(self, seconds: float) -> None: ...


@dataclass(frozen=True)
class Jar:
    per_live_place: float
    most: float

    @classmethod
    def for_share(cls, share: float, limit: Limit) -> "Jar":
        return cls(share / (1 - share), max(1.0, share * limit.requests) if share else 0.0)


class LocalPlaces:
    batch_delay = 0.0

    def __init__(self, limit: Limit | None, batch_share: float = 0.0) -> None:
        self._limit = limit
        self._sent: deque[float] = deque()
        self._jar = Jar.for_share(batch_share, limit) if limit else None
        self._credit = 0.0

    async def claim(self, wanted: int, priority: Priority, spare: bool) -> tuple[int, float]:
        if self._limit is None:
            return wanted, 0.0
        now = time.monotonic()
        window = self._limit.per_seconds + WINDOW_MARGIN_SECONDS
        while self._sent and self._sent[0] <= now - window:
            self._sent.popleft()

        granted = min(wanted, self._limit.requests - len(self._sent))
        if priority is Priority.INTERACTIVE:
            earned = granted * self._jar.per_live_place
            self._credit = min(self._jar.most, self._credit + earned)
        elif not spare:
            granted = min(granted, math.floor(self._credit + 1e-9))
            self._credit -= granted

        self._sent.extend([now] * granted)
        is_full = len(self._sent) >= self._limit.requests
        return granted, self._sent[0] + window - now if is_full else 0.0

    async def give_back(self, count: int) -> None:
        for _ in range(min(count, len(self._sent))):
            self._sent.pop()

    async def rest(self, seconds: float) -> None:
        """The lane itself remembers this, and there is nobody else to tell."""


# Redis runs a script from start to end without interruption, so two gateways can never both
# take the last place. It also uses the clock of Redis, because gateways' clocks may differ.
CLAIM = """
local rest = redis.call('PTTL', KEYS[2])
if rest > 0 then return {0, rest} end

local limit, window, wanted = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local kind, per_live_place, most = ARGV[4], tonumber(ARGV[5]), tonumber(ARGV[6])
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)

local oldest = redis.call('LINDEX', KEYS[1], 0)
while oldest and tonumber(oldest) <= now - window do
  redis.call('LPOP', KEYS[1])
  oldest = redis.call('LINDEX', KEYS[1], 0)
end

local used = redis.call('LLEN', KEYS[1])
local granted = math.max(0, math.min(wanted, limit - used))
if kind ~= 'spare' then
  local credit = tonumber(redis.call('GET', KEYS[3]) or 0)
  if kind == 'live' then
    credit = math.min(most, credit + granted * per_live_place)
  else
    granted = math.min(granted, math.floor(credit + 1e-9))
    credit = credit - granted
  end
  redis.call('SET', KEYS[3], credit, 'PX', ARGV[7])
end

for _ = 1, granted do redis.call('RPUSH', KEYS[1], now) end
if granted > 0 then redis.call('PEXPIRE', KEYS[1], window) end
if used + granted < limit then return {granted, 0} end
return {granted, math.max(1, redis.call('LINDEX', KEYS[1], 0) + window - now)}
"""

REST = """
if redis.call('PTTL', KEYS[1]) < tonumber(ARGV[1]) then
  redis.call('SET', KEYS[1], 1, 'PX', ARGV[1])
end
"""


class SharedPlaces:
    """One count for all gateways. Without Redis, each gateway keeps to its own share."""

    batch_delay = SHARED_BATCH_DELAY_SECONDS

    def __init__(
        self, redis: Redis, name: str, limit: Limit, gateways: int, batch_share: float = 0.0
    ) -> None:
        self._redis = redis
        self._limit = limit
        self._sent_key, self._rest_key, self._jar_key = (
            f"lane:{{{name}}}:{part}" for part in ("sent", "rest", "jar")
        )
        self._jar = Jar.for_share(batch_share, limit)
        self._claim, self._rest = redis.register_script(CLAIM), redis.register_script(REST)
        share = max(1, limit.requests // gateways)
        own_limit = Limit(requests=share, per_seconds=limit.per_seconds)
        self._own_share = LocalPlaces(own_limit, batch_share)
        self._redis_down_until = 0.0

    def _redis_failed(self, error: RedisError) -> None:
        logger.error("redis is unavailable, using our own share of the limit: %s", error)
        self._redis_down_until = time.monotonic() + REDIS_RETRY_SECONDS

    async def claim(self, wanted: int, priority: Priority, spare: bool) -> tuple[int, float]:
        if time.monotonic() >= self._redis_down_until:
            window = round((self._limit.per_seconds + WINDOW_MARGIN_SECONDS) * 1000)
            kind = "live" if priority is Priority.INTERACTIVE else "spare" if spare else "batch"
            jar = [self._jar.per_live_place, self._jar.most, JAR_LIFETIME_MS]
            try:
                granted, wait_ms = await self._claim(
                    keys=[self._sent_key, self._rest_key, self._jar_key],
                    args=[self._limit.requests, window, wanted, kind, *jar],
                )
                return granted, wait_ms / 1000
            except RedisError as error:
                self._redis_failed(error)
        return await self._own_share.claim(wanted, priority, spare)

    async def give_back(self, count: int) -> None:
        if time.monotonic() < self._redis_down_until:
            return await self._own_share.give_back(count)
        try:
            await self._redis.rpop(self._sent_key, count)
        except RedisError as error:
            self._redis_failed(error)

    async def rest(self, seconds: float) -> None:
        try:
            await self._rest(keys=[self._rest_key], args=[round(seconds * 1000)])
        except RedisError as error:
            self._redis_failed(error)
