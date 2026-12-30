"""Sends the same traffic two ways, side by side, and streams what happens to the browser."""

import asyncio
import contextlib
import html
import inspect
import itertools
import pkgutil
import random
import re
import socket
import statistics
import textwrap
import time
from collections import deque
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path

import aiohttp
import orjson
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from pydantic import BaseModel, Field

from gateway.config import Config
from gateway.places import Priority
from gateway.routing import NoCapacity, Router
from simprovider.app import Settings, Simulator

WINDOW_SECONDS = 2
STATS_SECONDS = 10
REPLY = (
    "This answer comes from a simulated provider, so the words never change. "
    "What changes is how long you wait for the first one."
).split()
PATIENCE_SECONDS = {Priority.INTERACTIVE: 3.0, Priority.BATCH: 8.0}


class Controls(BaseModel):
    live: int = Field(default=30, ge=0, le=80)
    batch: int = Field(default=40, ge=0, le=80)
    limit: int = Field(default=50, ge=5, le=100)
    backup: bool = False
    batch_share: bool = True


@dataclass
class Job:
    id: int
    priority: Priority
    started: float = field(default_factory=time.monotonic)
    messages: list[dict] = field(default_factory=list)
    provider: str | None = None
    tell: Callable[..., None] = lambda kind, **details: None


class ProviderServer(uvicorn.Server):
    """Runs inside the demo's own server, which must keep handling Ctrl+C."""

    def capture_signals(self) -> contextlib.AbstractContextManager[None]:
        return contextlib.nullcontext()


class Side:
    """One way of handling the traffic, and what became of it."""

    def __init__(self) -> None:
        self.jobs: dict[int, Job] = {}
        self.lost: list[int] = []
        self.finished: deque[tuple[float, Priority, float | None]] = deque()

    def answering(self, job: Job, provider: str) -> None:
        job.provider = provider
        now = time.monotonic()
        self.finished.append((now, job.priority, now - job.started))
        job.tell("answering", waited=now - job.started, provider=provider)

    def gave_up(self, job: Job) -> None:
        self.lost.append(job.id)
        self.finished.append((time.monotonic(), job.priority, None))
        job.tell("gave_up", waited=time.monotonic() - job.started)

    def summary(self, priority: Priority) -> dict:
        waits = [wait for _, p, wait in self.finished if p is priority]
        answered = [wait for wait in waits if wait is not None]
        return {
            "answered": len(answered) / len(waits) if waits else None,
            "wait": statistics.median(answered) if answered else None,
        }

    def frame(self) -> dict:
        oldest = time.monotonic() - STATS_SECONDS
        while self.finished and self.finished[0][0] < oldest:
            self.finished.popleft()
        lost, self.lost = self.lost, []
        return {
            "jobs": [[j.id, j.priority is Priority.BATCH, j.provider] for j in self.jobs.values()],
            "lost": lost,
            "live": self.summary(Priority.INTERACTIVE),
            "batch": self.summary(Priority.BATCH),
        }


class Experiment:
    def __init__(self, controls: Controls, http: aiohttp.ClientSession) -> None:
        self.controls = controls
        self.http = http
        self.alone, self.gateway = Side(), Side()
        limited = Settings(
            chunks=len(REPLY),
            words=tuple(REPLY),
            rate_limit=controls.limit * WINDOW_SECONDS,
            window_seconds=WINDOW_SECONDS,
            count_rejected=False,
        )
        self.providers = {name: Simulator(limited) for name in ("alone", "a", "b")}
        self.refusals: deque[tuple[float, int, int]] = deque()
        self._ids = itertools.count()
        self._tasks: set[asyncio.Task] = set()

    async def __aenter__(self) -> "Experiment":
        self._servers = {}
        for name, provider in self.providers.items():
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            server = ProviderServer(
                uvicorn.Config(provider.app, log_level="critical", lifespan="off")
            )
            self._start(server.serve(sockets=[sock]))
            self._servers[name] = server, f"http://127.0.0.1:{sock.getsockname()[1]}/v1"
        limits = {
            "demo": {
                "requests": self.controls.limit * WINDOW_SECONDS,
                "per_seconds": WINDOW_SECONDS,
            }
        }
        targets = [{"provider": name, "model": "demo"} for name in ("a", "b")]
        config = Config(
            providers={n: {"base_url": self._servers[n][1], "limits": limits} for n in ("a", "b")},
            routes={
                "demo": {
                    "try": targets if self.controls.backup else targets[:1],
                    "max_wait_ms": PATIENCE_SECONDS[Priority.INTERACTIVE] * 1000,
                    "batch_max_wait_ms": PATIENCE_SECONDS[Priority.BATCH] * 1000,
                }
            },
            queue={"batch_share": 0.1 if self.controls.batch_share else 0},
        )
        self.route = config.routes["demo"]
        self.router = Router(config, self.http)
        self._start(self._traffic())
        return self

    async def __aexit__(self, *_) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self.router.close()

    def _start(self, work) -> None:
        task = asyncio.create_task(work)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _traffic(self) -> None:
        while not all(server.started for server, _ in self._servers.values()):
            await asyncio.sleep(0.01)
        due = {Priority.INTERACTIVE: 0.0, Priority.BATCH: 0.0}
        rates = {Priority.INTERACTIVE: self.controls.live, Priority.BATCH: self.controls.batch}
        last = time.monotonic()
        while True:
            await asyncio.sleep(0.01)
            now = time.monotonic()
            for priority, rate in rates.items():
                due[priority] += rate * (now - last)
                while due[priority] >= 1:
                    due[priority] -= 1
                    job_id = next(self._ids)
                    for name in ("alone", "gateway"):
                        self._send(name, Job(job_id, priority))
            last = now

    def _send(self, name: str, job: Job) -> None:
        side, send = {
            "alone": (self.alone, self._alone),
            "gateway": (self.gateway, self._through_gateway),
        }[name]
        self._start(self._run(side, send, job))

    async def chat(self, message: str) -> AsyncIterator[bytes]:
        """Send one message both ways at the same moment and report what happens to each."""
        events: asyncio.Queue[dict] = asyncio.Queue()
        job_id = next(self._ids)
        yield orjson.dumps({"kind": "sent", "job": job_id}) + b"\n"
        waiting = {"alone", "gateway"}
        for name in waiting:

            def tell(kind: str, side: str = name, **details) -> None:
                events.put_nowait({"side": side, "kind": kind} | details)

            messages = [{"role": "user", "content": message}]
            self._send(name, Job(job_id, Priority.INTERACTIVE, messages=messages, tell=tell))
        while waiting:
            event = await events.get()
            if event["kind"] == "end":
                waiting.discard(event["side"])
            yield orjson.dumps(event) + b"\n"

    async def _run(self, side: Side, send, job: Job) -> None:
        side.jobs[job.id] = job
        try:
            await send(job)
        except (aiohttp.ClientError, NoCapacity):
            side.gave_up(job)
        finally:
            del side.jobs[job.id]
            job.tell("end")

    async def _alone(self, job: Job) -> None:
        url = f"{self._servers['alone'][1]}/chat/completions"
        for attempt in itertools.count():
            async with self.http.post(
                url, json={"model": "demo", "messages": job.messages}
            ) as response:
                if response.status == 200:
                    self.alone.answering(job, "a")
                    await self._listen(job, response)
                    return
            job.tell("refused")
            wait = 0.1 * 2**attempt * random.uniform(0.5, 1.5)
            patience = job.started + PATIENCE_SECONDS[job.priority] - time.monotonic()
            if patience <= 0:
                self.alone.gave_up(job)
                return
            await asyncio.sleep(min(wait, patience))

    async def _through_gateway(self, job: Job) -> None:
        async def client_gone() -> bool:
            return False

        answer = await self.router.dispatch(
            self.route, {"messages": job.messages}, job.priority, client_gone
        )
        self.gateway.answering(job, answer.target.provider)
        await self._listen(job, answer.response, answer.first_chunk)

    async def _listen(self, job: Job, response: aiohttp.ClientResponse, start: bytes = b"") -> None:
        if not job.messages:
            await response.read()
            return
        buffer = start
        while True:
            *lines, buffer = buffer.split(b"\n")
            for line in lines:
                if line.startswith(b"data: {"):
                    for choice in orjson.loads(line[6:])["choices"]:
                        job.tell("word", text=choice["delta"]["content"])
            chunk = await response.content.readany()
            if not chunk:
                return
            buffer += chunk

    def frame(self) -> bytes:
        now = time.monotonic()
        rejected = {name: provider.stats["rejected"] for name, provider in self.providers.items()}
        self.refusals.append((now, rejected["alone"], rejected["a"] + rejected["b"]))
        while self.refusals[0][0] < now - STATS_SECONDS:
            self.refusals.popleft()
        then, alone, gateway = self.refusals[0]
        seconds = max(now - then, 1)
        frame = {
            "controls": self.controls.model_dump(),
            "alone": self.alone.frame() | {"refused": (self.refusals[-1][1] - alone) / seconds},
            "gateway": self.gateway.frame()
            | {"refused": (self.refusals[-1][2] - gateway) / seconds},
        }
        return b"data: " + orjson.dumps(frame) + b"\n\n"


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0)) as http:
        app.state.http = http
        app.state.experiments = {}
        yield


app = FastAPI(lifespan=lifespan)


HERE = Path(__file__).parent


def show_code(reference: re.Match) -> str:
    if (file := HERE.parent / reference[1]).is_file():
        source = html.escape(file.read_text().strip())
        return f"<figure><figcaption>{reference[1]}</figcaption><pre>{source}</pre></figure>"
    code = pkgutil.resolve_name(reference[1])
    if isinstance(code, str):
        source = html.escape(code.strip())
        return f"<figure><figcaption>{reference[1]}</figcaption><pre>{source}</pre></figure>"
    file = Path(inspect.getsourcefile(code)).relative_to(HERE.parent)
    lines, start = inspect.getsourcelines(code)
    source = html.escape(textwrap.dedent("".join(lines)))
    return f"<figure><figcaption>{file}:{start}</figcaption><pre>{source}</pre></figure>"


@app.get("/")
async def page() -> FileResponse:
    return FileResponse(HERE / "index.html")


@app.get("/style.css")
async def style() -> FileResponse:
    return FileResponse(HERE / "style.css")


@app.get("/guide")
async def guide() -> HTMLResponse:
    """The guide shows the real source, so what it explains cannot drift from the code."""
    text = (HERE / "guide.html").read_text()
    return HTMLResponse(re.sub(r"\{\{code (\S+)\}\}", show_code, text))


@app.get("/events")
async def events(id: str, controls: str = "{}") -> StreamingResponse:
    """Runs one experiment for as long as the page stays connected."""
    chosen = Controls.model_validate_json(controls)

    async def frames():
        async with Experiment(chosen, app.state.http) as experiment:
            app.state.experiments[id] = experiment
            try:
                while True:
                    yield experiment.frame()
                    await asyncio.sleep(0.1)
            finally:
                del app.state.experiments[id]

    return StreamingResponse(frames(), media_type="text/event-stream")


class Message(BaseModel):
    experiment: str
    text: str = Field(min_length=1, max_length=2000)


@app.post("/chat")
async def chat(message: Message) -> StreamingResponse:
    experiment = app.state.experiments.get(message.experiment)
    if experiment is None:
        raise HTTPException(409, "this experiment is no longer running")
    return StreamingResponse(experiment.chat(message.text), media_type="application/x-ndjson")
