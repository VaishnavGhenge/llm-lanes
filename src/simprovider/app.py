"""A fake LLM provider that speaks the OpenAI streaming format and can run out of capacity."""

import asyncio
import itertools
import math
import os
import time
import uuid
from collections import deque
from dataclasses import dataclass

import orjson
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse


@dataclass
class Settings:
    first_token_seconds: float = 0.3
    chunk_seconds: float = 0.04
    chunks: int = 50
    words: tuple[str, ...] = ("word",)
    rate_limit: int = 0
    window_seconds: float = 2
    count_rejected: bool = True
    reject_seconds: float = 0.05

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ.get
        return cls(
            first_token_seconds=float(env("FIRST_TOKEN_MS", "300")) / 1000,
            chunk_seconds=float(env("CHUNK_MS", "40")) / 1000,
            chunks=int(env("CHUNKS", "50")),
            rate_limit=int(env("RATE_LIMIT", "0")),
            window_seconds=float(env("WINDOW_SECONDS", "2")),
            count_rejected=env("COUNT_REJECTED", "1") == "1",
            reject_seconds=float(env("REJECT_MS", "50")) / 1000,
        )


def sse(payload: dict) -> bytes:
    return b"data: " + orjson.dumps(payload) + b"\n\n"


class Simulator:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.stats = {"active": 0, "completed": 0, "accepted": 0, "rejected": 0}
        self._window: deque[float] = deque()
        self.app = FastAPI()
        self.app.post("/v1/chat/completions")(self.chat_completions)
        self.app.get("/stats")(self.read_stats)

    async def read_stats(self) -> dict:
        return self.stats

    def seconds_until_room(self) -> int:
        """Return 0 if the request fits the rate limit, otherwise how long to stay away."""
        limit, window = self.settings.rate_limit, self._window
        if not limit:
            return 0
        now = time.monotonic()
        while window and window[0] <= now - self.settings.window_seconds:
            window.popleft()
        fits = len(window) < limit
        if fits or self.settings.count_rejected:
            window.append(now)
        if fits:
            return 0
        frees_at = window[len(window) - limit] + self.settings.window_seconds
        return max(1, math.ceil(frees_at - now))

    async def generate(self, completion_id: str, count_tokens: bool):
        chunks = self.settings.chunks
        self.stats["active"] += 1
        try:
            for word in itertools.islice(itertools.cycle(self.settings.words), chunks):
                delta = {"index": 0, "delta": {"content": f"{word} "}}
                yield sse({"id": completion_id, "choices": [delta]})
                await asyncio.sleep(self.settings.chunk_seconds)
            if count_tokens:
                usage = {"prompt_tokens": 10, "completion_tokens": chunks}
                yield sse({"id": completion_id, "choices": [], "usage": usage})
            yield b"data: [DONE]\n\n"
            self.stats["completed"] += 1
        finally:
            self.stats["active"] -= 1

    async def chat_completions(self, request: Request) -> Response:
        payload = orjson.loads(await request.body())
        options = payload.get("stream_options") or {}
        if wait := self.seconds_until_room():
            self.stats["rejected"] += 1
            await asyncio.sleep(self.settings.reject_seconds)
            body = {"error": {"message": "rate limit reached"}}
            return JSONResponse(body, 429, headers={"Retry-After": str(wait)})
        self.stats["accepted"] += 1
        # Sleeping before the response starts makes time to first byte equal time to first token,
        # which is what the load tests measure.
        await asyncio.sleep(self.settings.first_token_seconds)
        return StreamingResponse(
            self.generate(f"sim-{uuid.uuid4().hex}", bool(options.get("include_usage"))),
            media_type="text/event-stream",
        )


app = Simulator(Settings.from_env()).app
