"""One lane per provider and model: who may go next when a place opens."""

import asyncio
import bisect
import contextlib
import itertools
import time
from dataclasses import dataclass, field

from gateway.config import Queue
from gateway.places import Places, Priority


class QueueFull(Exception):
    pass


_arrivals = itertools.count()


@dataclass(order=True)
class Ticket:
    """One request's place in line. It keeps its place if it has to queue again."""

    arrival: int = field(default_factory=lambda: next(_arrivals), init=False)
    priority: Priority = field(compare=False)
    granted: asyncio.Future | None = field(default=None, compare=False)


class Lane:
    def __init__(self, places: Places, queue: Queue) -> None:
        self._places = places
        self._queue = queue
        self._rest_until = 0.0
        self._opens_at = 0.0
        self._waiting: dict[Priority, list[Ticket]] = {p: [] for p in Priority}
        self._changed = asyncio.Event()
        self._serving: asyncio.Task | None = None

    def room_in(self) -> float:
        """Seconds until it is worth asking for a place again, as far as we know."""
        return max(0.0, max(self._rest_until, self._opens_at) - time.monotonic())

    def spare_in(self) -> float:
        """Seconds until batch may take whatever live chats left."""
        opened = max(self._rest_until, self._opens_at)
        return max(0.0, opened + self._places.batch_delay - time.monotonic())

    async def rest(self, seconds: float) -> None:
        self._rest_until = max(self._rest_until, time.monotonic() + seconds)
        await self._places.rest(seconds)

    async def take(self, priority: Priority) -> bool:
        """Use a place now if there is room and nobody is waiting for it."""
        opens_in = self.spare_in() if priority is Priority.BATCH else self.room_in()
        if opens_in > 0 or any(self._waiting.values()):
            return False
        return await self._claim(1, priority, spare=True) == 1

    async def _claim(self, wanted: int, priority: Priority, spare: bool) -> int:
        granted, opens_in = await self._places.claim(wanted, priority, spare)
        if opens_in:
            self._opens_at = time.monotonic() + opens_in
        return granted

    async def give_back(self, count: int = 1) -> None:
        """Return places that were granted but never used."""
        await self._places.give_back(count)
        self._opens_at = 0.0
        self._changed.set()

    def join(self, ticket: Ticket) -> None:
        line = self._waiting[ticket.priority]
        if len(line) >= self._queue.max_waiting:
            raise QueueFull
        bisect.insort(line, ticket)
        self._changed.set()
        if self._serving is None or self._serving.done():
            self._serving = asyncio.create_task(self._serve())

    def leave(self, ticket: Ticket) -> None:
        if ticket in self._waiting[ticket.priority]:
            self._waiting[ticket.priority].remove(ticket)

    def _line(self, priority: Priority) -> list[Ticket]:
        """Who is still waiting. Another lane may have served some of them already."""
        line = self._waiting[priority]
        while line and line[0].granted.done():
            line.pop(0)
        return line

    async def _serve(self) -> None:
        """Hand out places for as long as somebody is in line."""
        while self._line(Priority.INTERACTIVE) or self._line(Priority.BATCH):
            self._changed.clear()
            if self.room_in() == 0:
                await self._hand_out(Priority.BATCH)
                await self._hand_out(Priority.INTERACTIVE)
            if self.spare_in() == 0:
                await self._hand_out(Priority.BATCH, spare=True)
            wait = self.spare_in() if self.room_in() == 0 else self.room_in()
            if wait > 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._changed.wait(), wait)

    async def _hand_out(self, priority: Priority, spare: bool = False) -> None:
        if self.room_in() > 0 or not (line := self._line(priority)):
            return
        granted = await self._claim(len(line), priority, spare)
        for used in range(granted):
            if not (line := self._line(priority)):
                await self.give_back(granted - used)
                return
            line.pop(0).granted.set_result(self)

    def close(self) -> None:
        if self._serving:
            self._serving.cancel()
