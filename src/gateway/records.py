"""Hand records over to a slower system without making anyone wait for it."""

import asyncio
import logging
from typing import Protocol

from confluent_kafka import KafkaException, Producer

from gateway.meter import Record

logger = logging.getLogger(__name__)

BATCH = 500
MOST_WAITING = 100_000
RETRY_SECONDS = 0.5
CLOSE_SECONDS = 10
KAFKA_TIMEOUT_MS = 5000


class Destination(Protocol):
    async def deliver(self, records: list[Record]) -> None: ...

    async def close(self) -> None: ...


async def deliver(destination: Destination, records: list[Record]) -> None:
    """Try until it is there. This can deliver twice, so the ledger ignores ids it knows."""
    while True:
        try:
            return await destination.deliver(records)
        except Exception as error:
            logger.warning("%d records wait: %s", len(records), type(error).__name__)
            await asyncio.sleep(RETRY_SECONDS)


class Outbox:
    """Records wait here, in memory, until the destination has them."""

    def __init__(self, destination: Destination) -> None:
        self._destination = destination
        self._line: asyncio.Queue[Record] = asyncio.Queue(MOST_WAITING)
        self._sender = asyncio.create_task(self._send())

    async def add(self, record: Record) -> None:
        try:
            self._line.put_nowait(record)
        except asyncio.QueueFull:
            logger.error("lost a record, too many are waiting: %s", record.model_dump_json())

    async def _send(self) -> None:
        while True:
            records = [await self._line.get()]
            while len(records) < BATCH and not self._line.empty():
                records.append(self._line.get_nowait())
            await deliver(self._destination, records)
            for _ in records:
                self._line.task_done()

    async def close(self) -> None:
        try:
            await asyncio.wait_for(self._line.join(), CLOSE_SECONDS)
        except TimeoutError:
            logger.error("stopped while records were still waiting")
        self._sender.cancel()
        await self._destination.close()


class Kafka:
    def __init__(self, servers: str, topic: str) -> None:
        self._topic = topic
        settings = {
            "bootstrap.servers": servers,
            "acks": "all",
            "message.timeout.ms": KAFKA_TIMEOUT_MS,
        }
        self._producer = Producer(settings, logger=logger)

    async def deliver(self, records: list[Record]) -> None:
        """Return when Kafka has confirmed every record."""
        await asyncio.to_thread(self._send, records)

    def _send(self, records: list[Record]) -> None:
        errors = []

        def confirm(error, _message) -> None:
            if error:
                errors.append(error)

        for record in records:
            value = record.model_dump_json().encode()
            self._producer.produce(self._topic, value, on_delivery=confirm)
        self._producer.flush()
        if errors:
            raise KafkaException(errors[0])

    async def close(self) -> None:
        pass
