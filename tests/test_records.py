"""Records reach the books once, whatever breaks on the way."""

import asyncio
import uuid

import asyncpg
import pytest
from confluent_kafka import KafkaException

from billing.__main__ import join, read
from gateway.ledger import Ledger
from gateway.meter import Record
from gateway.records import Kafka, Outbox

SERVER = "postgresql://llm_lanes@127.0.0.1:5499"
KAFKA = "127.0.0.1:9392"


def record() -> Record:
    return Record(user_name="asha", route="demo", provider="p", model="m", complete=True)


@pytest.fixture
async def database():
    name = f"test_{uuid.uuid4().hex}"
    try:
        admin = await asyncpg.connect(f"{SERVER}/llm_lanes", timeout=2)
    except OSError:
        pytest.skip("needs: docker compose up -d postgres kafka")
    await admin.execute(f"CREATE DATABASE {name}")
    yield f"{SERVER}/{name}"
    await admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
    await admin.close()


async def count(url: str) -> int:
    connection = await asyncpg.connect(url)
    try:
        return await connection.fetchval("SELECT count(*) FROM usage_records")
    except asyncpg.UndefinedTableError:
        return 0
    finally:
        await connection.close()


async def test_the_same_record_twice_is_one_row(database):
    ledger, once = Ledger(database), record()
    await ledger.deliver([once])
    await ledger.deliver([once, record()])
    assert await count(database) == 2
    await ledger.close()


class Broken:
    """Fails twice, then works."""

    def __init__(self) -> None:
        self.tries = 0
        self.got = []

    async def deliver(self, records) -> None:
        self.tries += 1
        if self.tries < 3:
            raise ConnectionError
        self.got += records

    async def close(self) -> None:
        pass


async def test_records_wait_until_the_destination_is_back(monkeypatch):
    monkeypatch.setattr("gateway.records.RETRY_SECONDS", 0.01)
    destination = Broken()
    outbox, sent = Outbox(destination), [record() for _ in range(5)]
    for each in sent:
        await outbox.add(each)
    await outbox.close()
    assert destination.got == sent


async def read_all(consumer, wanted: int) -> list[Record]:
    records = []
    async with asyncio.timeout(20):
        while len(records) < wanted:
            records += await asyncio.to_thread(read, consumer)
    return records


async def test_a_billing_service_that_dies_before_it_is_done_counts_nothing_twice(database):
    topic, ledger = f"test-{uuid.uuid4().hex}", Ledger(database)
    sent = [record() for _ in range(20)]
    await Kafka(KAFKA, topic).deliver(sent)

    dies = join(KAFKA, topic)
    await ledger.deliver(await read_all(dies, 20))
    dies.close()

    takes_over = join(KAFKA, topic)
    again = await read_all(takes_over, 20)
    await ledger.deliver(again)
    takes_over.close()
    await ledger.close()

    assert {r.id for r in again} == {r.id for r in sent}
    assert await count(database) == 20


async def test_kafka_refusing_is_an_error_so_the_records_are_kept(monkeypatch):
    monkeypatch.setattr("gateway.records.KAFKA_TIMEOUT_MS", 300)
    with pytest.raises(KafkaException):
        await Kafka("127.0.0.1:1", "nowhere").deliver([record()])
