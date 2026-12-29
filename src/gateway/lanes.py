"""One lane per provider and model: who may go next, and when there is room."""

import asyncio
import bisect
import itertools
import time
from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum

from gateway.config import Limit, Queue

# The provider starts counting when a request arrives, which is later than when we sent it.
# Reusing a place without this margin gets refused.
WINDOW_MARGIN_SECONDS = 0.1


class Priority(StrEnum):
    INTERACTIVE = "interactive"
    BATCH = "batch"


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
    def __init__(self, limit: Limit | None, queue: Queue) -> None:
        self._limit = limit
        self._queue = queue
        self._rest_until = 0.0
        self._sent: deque[float] = deque()
        self._waiting: dict[Priority, list[Ticket]] = {p: [] for p in Priority}
        self._batch_credit = 0.0
        self._timer: asyncio.TimerHandle | None = None

    def room_in(self) -> float:
        """Seconds until the provider should accept another request."""
        now = time.monotonic()
        wait = self._rest_until - now
        if self._limit:
            window = self._limit.per_seconds + WINDOW_MARGIN_SECONDS
            while self._sent and self._sent[0] <= now - window:
                self._sent.popleft()
            if len(self._sent) >= self._limit.requests:
                wait = max(wait, self._sent[0] + window - now)
        return max(0.0, wait)

    def rest(self, seconds: float) -> None:
        self._rest_until = max(self._rest_until, time.monotonic() + seconds)
        self._schedule()

    def take(self) -> bool:
        """Use a place now if there is room and nobody is waiting for it."""
        if self.room_in() > 0 or any(self._waiting.values()):
            return False
        self._record()
        return True

    def _record(self) -> None:
        if self._limit:
            self._sent.append(time.monotonic())

    def give_back(self) -> None:
        """Return a place that was granted but never used."""
        if self._sent:
            self._sent.pop()
        self._pump()

    def join(self, ticket: Ticket) -> None:
        line = self._waiting[ticket.priority]
        if len(line) >= self._queue.max_waiting:
            raise QueueFull
        bisect.insort(line, ticket)
        self._pump()

    def leave(self, ticket: Ticket) -> None:
        if ticket in self._waiting[ticket.priority]:
            self._waiting[ticket.priority].remove(ticket)

    def _next(self) -> Ticket | None:
        for line in self._waiting.values():
            while line and line[0].granted.done():
                line.pop(0)
        interactive, batch = self._waiting[Priority.INTERACTIVE], self._waiting[Priority.BATCH]
        if interactive and batch:
            self._batch_credit += self._queue.batch_share
            if self._batch_credit >= 1:
                self._batch_credit -= 1
                return batch.pop(0)
        line = interactive or batch
        return line.pop(0) if line else None

    def _pump(self) -> None:
        while self.room_in() == 0 and (ticket := self._next()):
            self._record()
            ticket.granted.set_result(self)
        self._schedule()

    def _schedule(self) -> None:
        if self._timer:
            self._timer.cancel()
            self._timer = None
        if any(self._waiting.values()):
            self._timer = asyncio.get_running_loop().call_later(self.room_in(), self._pump)
