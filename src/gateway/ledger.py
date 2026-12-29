"""The books in PostgreSQL: one row for each answer."""

import asyncpg

from gateway.meter import Record

SCHEMA = """
CREATE TABLE IF NOT EXISTS usage_records (
    id uuid PRIMARY KEY,
    at timestamptz NOT NULL,
    user_name text NOT NULL,
    route text NOT NULL,
    provider text NOT NULL,
    model text NOT NULL,
    complete boolean NOT NULL,
    input_tokens integer,
    output_tokens integer,
    cost_usd numeric
)
"""

INSERT = """
INSERT INTO usage_records
    (id, at, user_name, route, provider, model, complete, input_tokens, output_tokens, cost_usd)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (id) DO NOTHING
"""


class Ledger:
    def __init__(self, url: str, connections: int = 1, timeout_seconds: float = 10) -> None:
        self._url = url
        self._connections = connections
        self._timeout = timeout_seconds
        self._pool: asyncpg.Pool | None = None

    async def deliver(self, records: list[Record]) -> None:
        """Write all of these or none. Writing the same record twice changes nothing."""
        if self._pool is None:
            pool = await asyncpg.create_pool(
                self._url,
                min_size=1,
                max_size=self._connections,
                timeout=self._timeout,
                command_timeout=self._timeout,
            )
            await pool.execute(SCHEMA)
            self._pool = pool
        rows = [tuple(record.model_dump().values()) for record in records]
        await self._pool.executemany(INSERT, rows)

    async def close(self) -> None:
        if self._pool:
            self._pool.terminate()
