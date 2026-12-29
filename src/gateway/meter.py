"""Find out what one answer cost while it passes by."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Protocol
from uuid import UUID, uuid4

import orjson
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from gateway.config import Price
from gateway.routing import Answer

MILLION = 1_000_000


class Usage(BaseModel):
    prompt_tokens: int = Field(ge=0, lt=2**31)
    completion_tokens: int = Field(ge=0, lt=2**31)


class Record(BaseModel):
    """One line in the books. Tokens and cost are None when the provider did not tell us."""

    model_config = ConfigDict(frozen=True)

    id: UUID = Field(default_factory=uuid4)
    at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    user_name: str
    route: str
    provider: str
    model: str
    complete: bool
    input_tokens: int | None = None
    output_tokens: int | None = None
    cost_usd: Decimal | None = None


class Books(Protocol):
    async def add(self, record: Record) -> None: ...

    async def close(self) -> None: ...


def ask_for_usage(payload: dict) -> dict:
    """OpenAI only counts the tokens of a streamed answer when the request asks for it."""
    options = payload.get("stream_options") or {}
    if not payload.get("stream") or not isinstance(options, dict):
        return payload
    return {**payload, "stream_options": {**options, "include_usage": True}}


def wants_usage(payload: dict) -> bool:
    options = payload.get("stream_options")
    return isinstance(options, dict) and bool(options.get("include_usage"))


class Meter:
    def __init__(
        self,
        books: Books,
        answer: Answer,
        price: Price | None,
        user_name: str,
        route: str,
        show_usage: bool,
    ) -> None:
        self._books = books
        self._answer = answer
        self._price = price
        self._user_name = user_name
        self._route = route
        self._show_usage = show_usage
        self._streamed = answer.response.content_type == "text/event-stream"
        self._held = b""
        self._usage: Usage | None = None

    def read(self, chunk: bytes) -> bytes:
        """Return what the app should get. Only an unfinished line is held back."""
        if not self._streamed:
            self._held += chunk
            return chunk
        if not self._held and chunk.endswith(b"\n") and b'"usage"' not in chunk:
            return chunk
        *lines, self._held = (self._held + chunk).split(b"\n")
        return b"".join(line + b"\n" for line in lines if self._keep(line))

    def rest(self) -> bytes:
        """Return the last line of a stream that does not end with a line break."""
        return self._held if self._streamed else b""

    def _keep(self, line: bytes) -> bool:
        if not line.startswith(b"data:") or b'"usage"' not in line:
            return True
        found = self._look(line.removeprefix(b"data:"))
        # Apps that did not ask for the token counts may crash on an event without choices.
        return self._show_usage or found is None or bool(found.get("choices"))

    def _look(self, body: bytes) -> dict | None:
        """Remember the token counts, and return the event they were in."""
        try:
            event = orjson.loads(body)
            self._usage = Usage.model_validate(event["usage"])
        except (orjson.JSONDecodeError, KeyError, TypeError, ValidationError):
            return None
        return event

    async def close(self, complete: bool) -> None:
        if not self._streamed:
            self._look(self._held)
        usage, cost = self._usage, None
        if usage and self._price:
            cost = (
                usage.prompt_tokens * self._price.input_per_million
                + usage.completion_tokens * self._price.output_per_million
            ) / MILLION
        await self._books.add(
            Record(
                user_name=self._user_name,
                route=self._route,
                provider=self._answer.target.provider,
                model=self._answer.target.model,
                complete=complete,
                input_tokens=usage.prompt_tokens if usage else None,
                output_tokens=usage.completion_tokens if usage else None,
                cost_usd=cost,
            )
        )
