"""The HTTP API. It checks input, calls the broker and maps errors to status codes."""

import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any

from fastapi import FastAPI, Query, Request, Response
from fastapi import Path as UrlPath
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from .broker import Broker, Config, Conflict, NotFound
from .metrics import render
from .wal import LogFailed

MAX_PAYLOAD = 256 * 1024

QueueName = Annotated[str, UrlPath(pattern=r"^[A-Za-z0-9_.-]{1,64}$")]
LeaseSeconds = Annotated[float, Field(gt=0, le=3600)]


class EnqueueBody(BaseModel):
    payload: Any = None
    key: str | None = Field(None, min_length=1, max_length=200, description="Idempotency key")
    delay: float = Field(0, ge=0, le=30 * 86400, description="Seconds before the job may run")
    max_attempts: int = Field(5, ge=1, le=100)


class LeaseBody(BaseModel):
    worker: str = Field(min_length=1, max_length=200)
    max_jobs: int = Field(1, ge=1, le=100)
    lease_for: LeaseSeconds = 30
    wait: float = Field(0, ge=0, le=30, description="Seconds to wait if the queue is empty")


class TokenBody(BaseModel):
    token: str


class HeartbeatBody(TokenBody):
    lease_for: LeaseSeconds = 30


class FailBody(TokenBody):
    error: str = Field("", max_length=4000)
    retry: bool = True


def create_app(directory: Path, config: Config | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.broker = Broker(directory, config)
        app.state.broker.start()
        yield
        await app.state.broker.close()

    app = FastAPI(title="Holdfast", lifespan=lifespan)

    def on_error(error_type: type[Exception], status: int) -> None:
        async def handler(_: Request, error: Exception) -> JSONResponse:
            return JSONResponse({"error": str(error)}, status)

        app.add_exception_handler(error_type, handler)

    on_error(NotFound, 404)
    on_error(Conflict, 409)
    on_error(LogFailed, 503)

    def broker() -> Broker:
        return app.state.broker

    @app.post("/queues/{queue}/jobs", status_code=201)
    async def enqueue(queue: QueueName, body: EnqueueBody, response: Response):
        try:
            size = len(json.dumps(body.payload, ensure_ascii=False, allow_nan=False).encode())
        except ValueError:
            # Python's parser accepts NaN and broken Unicode, but neither can be sent back out,
            # so a worker could never receive such a job.
            return JSONResponse({"error": "payload is not valid JSON"}, 422)
        if size > MAX_PAYLOAD:
            return JSONResponse({"error": f"payload is over {MAX_PAYLOAD} bytes"}, 413)
        job, created = await broker().enqueue(
            queue, body.payload, body.key, body.delay, body.max_attempts
        )
        if not created:
            response.status_code = 200
        return {"id": job.id, "created": created}

    @app.post("/queues/{queue}/lease")
    async def lease(queue: QueueName, body: LeaseBody):
        jobs = await broker().lease(queue, body.worker, body.max_jobs, body.lease_for, body.wait)
        wanted = ("id", "payload", "token", "attempts", "max_attempts", "lease_until")
        return {"jobs": [{name: job[name] for name in wanted} for job in jobs]}

    @app.post("/jobs/{job_id}/heartbeat")
    async def heartbeat(job_id: str, body: HeartbeatBody):
        job = await broker().heartbeat(job_id, body.token, body.lease_for)
        return {"lease_until": job.lease_until}

    @app.post("/jobs/{job_id}/ack")
    async def ack(job_id: str, body: TokenBody):
        job = await broker().ack(job_id, body.token)
        return {"state": job.state}

    @app.post("/jobs/{job_id}/fail")
    async def fail(job_id: str, body: FailBody):
        job = await broker().fail(job_id, body.token, body.error, body.retry)
        return {"state": job.state, "run_at": job.run_at}

    @app.get("/jobs/{job_id}")
    async def get_job(job_id: str):
        return public(await broker().get(job_id))

    @app.get("/queues/{queue}/dead")
    async def dead_jobs(queue: QueueName, limit: Annotated[int, Query(ge=1, le=1000)] = 100):
        return {"jobs": [public(job) for job in await broker().dead_jobs(queue, limit)]}

    @app.post("/jobs/{job_id}/redrive")
    async def redrive(job_id: str):
        return public(await broker().redrive(job_id))

    @app.get("/stats")
    async def stats():
        return {
            queue: {state: n for state, n in counts.items() if n}
            for queue, counts in broker().state.counts.items()
        }

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics():
        return render(broker())

    @app.get("/healthz")
    async def healthz():
        broker().store.wal.check()
        return {"ok": True}

    return app


def public(job) -> dict:
    """A job without its lease token, which would let anyone finish it."""
    fields = job.to_dict()
    del fields["token"]
    return fields


def app_from_env() -> FastAPI:
    """Used by the command line, which passes settings through the environment."""
    config = Config(**json.loads(os.environ.get("HOLDFAST_CONFIG", "{}")))
    return create_app(Path(os.environ.get("HOLDFAST_DATA", "data")), config)
