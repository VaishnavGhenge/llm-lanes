"""The HTTP side of the gateway: read a request, stream the answer, explain what happened."""

import math
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import aiohttp
import orjson
from fastapi import FastAPI, Request
from fastapi.responses import Response, StreamingResponse

from gateway.config import Config, load_config
from gateway.places import Priority
from gateway.routing import Answer, ClientGone, NoCapacity, Router

CLIENT_CLOSED_REQUEST = 499


def error(status: int, code: str, message: str, headers: dict[str, str] | None = None) -> Response:
    body = orjson.dumps({"error": {"code": code, "message": message}})
    return Response(body, status_code=status, media_type="application/json", headers=headers)


async def relay(answer: Answer) -> AsyncIterator[bytes]:
    try:
        yield answer.first_chunk
        async for chunk in answer.response.content.iter_any():
            yield chunk
    except (aiohttp.ClientError, TimeoutError):
        if answer.response.content_type != "text/event-stream":
            raise
        failure = {"code": "stream_interrupted", "message": "the provider stopped mid-answer"}
        yield b"data: " + orjson.dumps({"error": failure}) + b"\n\n"
    finally:
        answer.response.close()


def explain(answer: Answer) -> dict[str, str]:
    return {
        "x-gateway-provider": answer.target.provider,
        "x-gateway-model": answer.target.model,
        "x-gateway-different-model": str(answer.target.different_model).lower(),
        "x-gateway-attempts": ",".join(answer.attempts),
        "x-gateway-queued-ms": str(round(answer.queued_seconds * 1000)),
    }


def create_app(config: Config | None = None) -> FastAPI:
    config = config or load_config(os.getenv("GATEWAY_CONFIG", "gateway.yaml"))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=2, sock_read=30)
        connector = aiohttp.TCPConnector(limit=0)
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as http:
            app.state.router = Router(config, http)
            yield
            await app.state.router.close()

    app = FastAPI(lifespan=lifespan)

    @app.post("/v1/chat/completions")
    async def chat_completions(request: Request) -> Response:
        try:
            payload = orjson.loads(await request.body())
            route = config.routes.get(payload["model"])
        except (orjson.JSONDecodeError, KeyError, TypeError):
            return error(400, "bad_request", "send a JSON object with a model")
        if route is None:
            return error(404, "unknown_model", f"no route named {payload['model']}")
        try:
            priority = Priority(request.headers.get("x-gateway-priority", Priority.INTERACTIVE))
        except ValueError:
            return error(400, "bad_request", "x-gateway-priority must be interactive or batch")

        try:
            answer = await request.app.state.router.dispatch(
                route, payload, priority, request.is_disconnected
            )
        except NoCapacity as full:
            headers = {
                "Retry-After": str(max(1, math.ceil(full.retry_after))),
                "x-gateway-attempts": ",".join(full.attempts),
            }
            return error(503, "no_capacity", "every provider for this model is full", headers)
        except ClientGone:
            return Response(status_code=CLIENT_CLOSED_REQUEST)

        return StreamingResponse(
            relay(answer),
            status_code=answer.response.status,
            media_type=answer.response.content_type,
            headers=explain(answer),
        )

    return app
