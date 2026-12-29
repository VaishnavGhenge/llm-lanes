"""A fake LLM provider that speaks the OpenAI streaming format and can run out of capacity."""

import asyncio
import math
import os
import time
import uuid
from collections import deque

import orjson
from fastapi import FastAPI
from fastapi.responses import JSONResponse, Response, StreamingResponse

FIRST_TOKEN_SECONDS = float(os.getenv("FIRST_TOKEN_MS", "300")) / 1000
CHUNK_SECONDS = float(os.getenv("CHUNK_MS", "40")) / 1000
CHUNKS = int(os.getenv("CHUNKS", "50"))
RATE_LIMIT = int(os.getenv("RATE_LIMIT", "0"))
WINDOW_SECONDS = float(os.getenv("WINDOW_SECONDS", "2"))
COUNT_REJECTED = os.getenv("COUNT_REJECTED", "1") == "1"
REJECT_SECONDS = float(os.getenv("REJECT_MS", "50")) / 1000

app = FastAPI()
stats = {"active": 0, "completed": 0, "accepted": 0, "rejected": 0}
window: deque[float] = deque()


def sse(payload: dict) -> bytes:
    return b"data: " + orjson.dumps(payload) + b"\n\n"


def seconds_until_room() -> int:
    """Return 0 if the request fits the rate limit, otherwise how long to stay away."""
    if not RATE_LIMIT:
        return 0
    now = time.monotonic()
    while window and window[0] <= now - WINDOW_SECONDS:
        window.popleft()
    fits = len(window) < RATE_LIMIT
    if fits or COUNT_REJECTED:
        window.append(now)
    if fits:
        return 0
    frees_at = window[len(window) - RATE_LIMIT] + WINDOW_SECONDS
    return max(1, math.ceil(frees_at - now))


async def generate(completion_id: str):
    stats["active"] += 1
    try:
        for _ in range(CHUNKS):
            yield sse(
                {"id": completion_id, "choices": [{"index": 0, "delta": {"content": "word "}}]}
            )
            await asyncio.sleep(CHUNK_SECONDS)
        usage = {"prompt_tokens": 10, "completion_tokens": CHUNKS, "total_tokens": 10 + CHUNKS}
        yield sse({"id": completion_id, "choices": [], "usage": usage})
        yield b"data: [DONE]\n\n"
        stats["completed"] += 1
    finally:
        stats["active"] -= 1


@app.post("/v1/chat/completions")
async def chat_completions() -> Response:
    if wait := seconds_until_room():
        stats["rejected"] += 1
        await asyncio.sleep(REJECT_SECONDS)
        return JSONResponse(
            {"error": {"message": "rate limit reached"}}, 429, headers={"Retry-After": str(wait)}
        )
    stats["accepted"] += 1
    # Sleeping before the response starts makes time to first byte equal time to first token,
    # which is what the load test measures.
    await asyncio.sleep(FIRST_TOKEN_SECONDS)
    return StreamingResponse(generate(f"sim-{uuid.uuid4().hex}"), media_type="text/event-stream")


@app.get("/stats")
async def read_stats() -> dict:
    return stats
