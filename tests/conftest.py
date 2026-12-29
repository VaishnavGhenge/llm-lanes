import asyncio
import contextlib
import socket

import aiohttp
import pytest
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

from gateway.app import create_app
from gateway.config import Config


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextlib.asynccontextmanager
async def serve(app):
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, port=port, log_level="critical"))
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await task


class FakeProvider:
    """Answers with the scripted replies in order, then repeats the last one."""

    def __init__(self, *replies) -> None:
        self.replies = list(replies)
        self.requests: list[dict] = []
        self.keys: list[str | None] = []
        self.app = FastAPI()
        self.app.post("/v1/chat/completions")(self.answer)

    async def answer(self, request: Request) -> Response:
        self.requests.append(await request.json())
        self.keys.append(request.headers.get("authorization"))
        reply = self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]
        return await reply()


def ok(text: str = "hello"):
    async def reply():
        async def body():
            yield f"data: {text}\n\n".encode()
            yield b"data: [DONE]\n\n"

        return StreamingResponse(body(), media_type="text/event-stream")

    return reply


def fail(status: int, retry_after: str | None = None):
    async def reply():
        headers = {"Retry-After": retry_after} if retry_after else None
        return JSONResponse({"error": {"message": f"status {status}"}}, status, headers=headers)

    return reply


def slow(seconds: float):
    async def reply():
        await asyncio.sleep(seconds)
        return await ok("late")()

    return reply


def dies_midway():
    async def reply():
        async def body():
            yield b"data: half\n\n"
            await asyncio.sleep(0.05)
            raise ConnectionError

        return StreamingResponse(body(), media_type="text/event-stream")

    return reply


@pytest.fixture
async def client():
    async with aiohttp.ClientSession() as session:
        yield session


@pytest.fixture
async def ask():
    """Run a gateway in front of the given providers and send it requests."""
    async with contextlib.AsyncExitStack() as stack:
        session = await stack.enter_async_context(aiohttp.ClientSession())

        async def start(
            providers: dict[str, FakeProvider],
            targets: list[dict],
            limits: dict | None = None,
            queue: dict | None = None,
            **route,
        ):
            urls = {
                name: {"base_url": await stack.enter_async_context(serve(p.app)) + "/v1"}
                for name, p in providers.items()
            }
            for name, limit in (limits or {}).items():
                urls[name]["limits"] = limit
            config = Config(
                providers=urls, routes={"demo": {"try": targets, **route}}, queue=queue or {}
            )
            gateway = await stack.enter_async_context(serve(create_app(config)))

            async def send(body=None, priority=None):
                url = f"{gateway}/v1/chat/completions"
                headers = {"x-gateway-priority": priority} if priority else None
                body = body or {"model": "demo"}
                async with session.post(url, json=body, headers=headers) as response:
                    return response, await response.text()

            return send

        yield start
