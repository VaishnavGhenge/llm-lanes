"""Moves records from Kafka to PostgreSQL. Stop it at any moment: it continues where it was."""

import asyncio
import logging
import os

from confluent_kafka import Consumer, KafkaException
from pydantic import ValidationError

from gateway.ledger import Ledger
from gateway.meter import Record
from gateway.records import BATCH, deliver

logger = logging.getLogger(__name__)

# How long Kafka waits before it gives the work of a crashed billing service to another one.
TAKEOVER_MS = 10_000


def join(servers: str, topic: str) -> Consumer:
    settings = {
        "bootstrap.servers": servers,
        "group.id": f"{topic}-billing",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": TAKEOVER_MS,
    }
    consumer = Consumer(settings, logger=logger)
    consumer.subscribe([topic])
    return consumer


def read(consumer: Consumer) -> list[Record]:
    records = []
    for message in consumer.consume(BATCH, timeout=1):
        if message.error():
            logger.warning("kafka: %s", message.error())
            continue
        try:
            records.append(Record.model_validate_json(message.value()))
        except ValidationError:
            place = f"{message.partition()}:{message.offset()}"
            logger.error("skipped an unreadable record at %s", place)
    return records


async def run(servers: str, topic: str, database_url: str) -> None:
    consumer, ledger = join(servers, topic), Ledger(database_url)
    while True:
        records = await asyncio.to_thread(read, consumer)
        if not records:
            continue
        await deliver(ledger, records)
        # Only now does Kafka hear that we are done. A crash before this line means the records
        # come again, and the ledger ignores the ones it already has.
        try:
            await asyncio.to_thread(consumer.commit, asynchronous=False)
        except KafkaException as error:
            logger.warning("not marked as done, so these may come again: %s", error)


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    topic = os.environ.get("KAFKA_TOPIC", "usage")
    asyncio.run(run(os.environ["KAFKA_SERVERS"], topic, os.environ["DATABASE_URL"]))
