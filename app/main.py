"""ASGI entrypoint: `uvicorn app.main:app`."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress

import structlog
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.api import router
from app.config import Settings, get_settings
from app.container import Container, build_container
from app.llm import LLM
from app.observability import REQUEST_LATENCY, REQUESTS, configure_logging, configure_tracing
from app.worker import run_worker

log = structlog.get_logger()


def create_app(settings: Settings | None = None, *, llm: LLM | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.env)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        container = build_container(settings, llm=llm)
        await container.start()
        app.state.container = container
        stop = asyncio.Event()
        worker_task = None
        # With the in-memory queue there is no external worker, so run one in-process.
        if settings.queue_backend == "memory":
            worker_task = asyncio.create_task(run_worker(container, stop, "inprocess"))
        try:
            yield
        finally:
            stop.set()
            if worker_task:
                worker_task.cancel()
                with suppress(asyncio.CancelledError):
                    await worker_task
            await container.close()

    app = FastAPI(
        title="Agent Workflow Platform",
        version="0.1.0",
        description="Durable Claude agents with tools, human-in-the-loop approvals and full traces.",
        lifespan=lifespan,
    )
    app.include_router(router)

    if settings.otel_enabled:
        configure_tracing(app, settings.service_name, settings.otel_endpoint)

    @app.middleware("http")
    async def request_context(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        request_id = request.headers.get("x-request-id") or uuid.uuid4().hex
        structlog.contextvars.bind_contextvars(request_id=request_id)
        start = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            log.exception("unhandled_error", path=request.url.path)
            response = JSONResponse({"detail": "Internal server error"}, status_code=500)
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        REQUESTS.labels(path, request.method, str(response.status_code)).inc()
        REQUEST_LATENCY.labels(path).observe(time.perf_counter() - start)
        response.headers["X-Request-ID"] = request_id
        structlog.contextvars.clear_contextvars()
        return response

    @app.get("/healthz", tags=["ops"])
    async def liveness() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", tags=["ops"])
    async def readiness(request: Request) -> JSONResponse:
        container: Container = request.app.state.container
        checks = {"store": await container.store.ping()}
        if container.redis is not None:
            try:
                checks["redis"] = bool(await container.redis.ping())
            except Exception:  # noqa: BLE001
                checks["redis"] = False
        ok = all(checks.values())
        return JSONResponse({"ready": ok, "checks": checks}, status_code=200 if ok else 503)

    @app.get("/metrics", tags=["ops"])
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


app = create_app()
