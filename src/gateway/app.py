"""The HTTP side of the gateway: read a request, stream the answer, explain what happened."""

import math
import os
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import aiohttp
import orjson
from fastapi import FastAPI, Request
from fastapi.responses import Response, StreamingResponse

from gateway.config import Config, load_config
from gateway.ledger import Ledger
from gateway.meter import Books, Meter, ask_for_usage, wants_usage
from gateway.places import Priority
from gateway.records import Kafka, Outbox
from gateway.routing import Answer, ClientGone, NoCapacity, Router

CLIENT_CLOSED_REQUEST = 499


def error(status: int, code: str, message: str, headers: dict[str, str] | None = None) -> Response:
    body = orjson.dumps({"error": {"code": code, "message": message}})
    return Response(body, status_code=status, media_type="application/json", headers=headers)


async def relay(answer: Answer, meter: Meter | None = None) -> AsyncIterator[bytes]:
    complete = False
    try:
        yield meter.read(answer.first_chunk) if meter else answer.first_chunk
        async for chunk in answer.response.content.iter_any():
            yield meter.read(chunk) if meter else chunk
        complete = True
        if meter:
            yield meter.rest()
    except (aiohttp.ClientError, TimeoutError):
        if answer.response.content_type != "text/event-stream":
            raise
        failure = {"code": "stream_interrupted", "message": "the provider stopped mid-answer"}
        yield b"data: " + orjson.dumps({"error": failure}) + b"\n\n"
    finally:
        answer.response.close()
        if meter:
            await meter.close(complete)


def explain(answer: Answer) -> dict[str, str]:
    return {
        "x-gateway-provider": answer.target.provider,
        "x-gateway-model": answer.target.model,
        "x-gateway-different-model": str(answer.target.different_model).lower(),
        "x-gateway-attempts": ",".join(answer.attempts),
        "x-gateway-queued-ms": str(round(answer.queued_seconds * 1000)),
    }


def open_books(config: Config) -> Books | None:
    if config.records is None:
        return None
    address = os.environ[config.records.address_env]
    return Outbox(
        Kafka(address, config.records.topic) if config.records.to == "kafka" else Ledger(address)
    )


def create_app(
    config: Config | None = None, open_books: Callable[[Config], Books | None] = open_books
) -> FastAPI:
    config = config or load_config(os.getenv("GATEWAY_CONFIG", "gateway.yaml"))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=2, sock_read=30)
        connector = aiohttp.TCPConnector(limit=0)
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as http:
            app.state.router = Router(config, http)
            app.state.books = books = open_books(config)
            yield
            await app.state.router.close()
            if books:
                await books.close()

    app = FastAPI(lifespan=lifespan)

    @app.get("/healthz")
    async def healthz() -> Response:
        return Response(status_code=204)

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

        books = request.app.state.books
        try:
            answer = await request.app.state.router.dispatch(
                route,
                ask_for_usage(payload) if books else payload,
                priority,
                request.is_disconnected,
            )
        except NoCapacity as full:
            headers = {
                "Retry-After": str(max(1, math.ceil(full.retry_after))),
                "x-gateway-attempts": ",".join(full.attempts),
            }
            return error(503, "no_capacity", "every provider for this model is full", headers)
        except ClientGone:
            return Response(status_code=CLIENT_CLOSED_REQUEST)

        meter = None
        if books and answer.response.status == 200:
            target = answer.target
            meter = Meter(
                books,
                answer,
                config.providers[target.provider].prices.get(target.model),
                user_name=request.headers.get("x-gateway-user", "unknown"),
                route=payload["model"],
                show_usage=wants_usage(payload),
            )
        return StreamingResponse(
            relay(answer, meter),
            status_code=answer.response.status,
            media_type=answer.response.content_type,
            headers=explain(answer),
        )

    return app
