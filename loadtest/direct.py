"""The simplest way to keep records: every answer writes its own row before it ends."""

import logging
import os

from fastapi import FastAPI

from gateway.app import create_app
from gateway.ledger import Ledger
from gateway.meter import Record


class Direct:
    def __init__(self, _config) -> None:
        self._ledger = Ledger(os.environ["DATABASE_URL"], connections=10, timeout_seconds=5)

    async def add(self, record: Record) -> None:
        try:
            await self._ledger.deliver([record])
        except Exception as error:
            logging.error("lost a record: %s", type(error).__name__)

    async def close(self) -> None:
        await self._ledger.close()


def app() -> FastAPI:
    return create_app(open_books=Direct)
