"""HTTP API (FastAPI). Versioned under /v1; every route is tenant-scoped."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse, StreamingResponse

from app.container import Container
from app.domain import (
    TERMINAL_EVENTS,
    ApprovalRequest,
    CreateRunRequest,
    Report,
    RunEvent,
    RunStatus,
    RunSummary,
    TraceEntry,
)
from app.services import ConflictError, NotFoundError

router = APIRouter(prefix="/v1")


def get_container(request: Request) -> Container:
    container: Container = request.app.state.container
    return container


ContainerDep = Annotated[Container, Depends(get_container)]


async def get_tenant(container: ContainerDep, x_api_key: Annotated[str | None, Header()] = None) -> str:
    """Authenticate the caller and resolve their tenant. Swap for OIDC/JWT in prod."""
    tenant = container.settings.api_key_map().get(x_api_key or "")
    if tenant is None:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid or missing X-API-Key")
    return tenant


TenantDep = Annotated[str, Depends(get_tenant)]


def _not_found(exc: NotFoundError) -> HTTPException:
    return HTTPException(status.HTTP_404_NOT_FOUND, f"Not found: {exc}")


@router.post("/runs", status_code=status.HTTP_202_ACCEPTED, response_model=RunSummary)
async def create_run(
    container: ContainerDep,
    tenant: TenantDep,
    body: CreateRunRequest,
    idempotency_key: Annotated[str | None, Header(max_length=200)] = None,
) -> JSONResponse:
    run, created = await container.runs.create_run(tenant, body, idempotency_key)
    return JSONResponse(
        status_code=status.HTTP_202_ACCEPTED if created else status.HTTP_200_OK,
        content=RunSummary.of(run).model_dump(mode="json"),
        headers={"Location": f"/v1/runs/{run.id}"},
    )


@router.get("/runs", response_model=list[RunSummary])
async def list_runs(
    container: ContainerDep,
    tenant: TenantDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    run_status: Annotated[RunStatus | None, Query(alias="status")] = None,
) -> list[RunSummary]:
    return [RunSummary.of(r) for r in await container.runs.list_runs(tenant, limit, run_status)]


@router.get("/runs/{run_id}", response_model=RunSummary)
async def get_run(container: ContainerDep, tenant: TenantDep, run_id: str) -> RunSummary:
    try:
        return RunSummary.of(await container.runs.get_run(tenant, run_id))
    except NotFoundError as exc:
        raise _not_found(exc) from exc


@router.post("/runs/{run_id}/approvals", response_model=RunSummary)
async def decide_approval(
    container: ContainerDep, tenant: TenantDep, run_id: str, body: ApprovalRequest,
    x_user: Annotated[str | None, Header(max_length=200)] = None,
) -> RunSummary:
    try:
        run = await container.runs.decide(tenant, run_id, body, decided_by=x_user or f"{tenant}:api-key")
    except NotFoundError as exc:
        raise _not_found(exc) from exc
    except ConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    return RunSummary.of(run)


@router.post("/runs/{run_id}/cancel", status_code=status.HTTP_202_ACCEPTED, response_model=RunSummary)
async def cancel_run(container: ContainerDep, tenant: TenantDep, run_id: str) -> RunSummary:
    try:
        return RunSummary.of(await container.runs.cancel(tenant, run_id))
    except NotFoundError as exc:
        raise _not_found(exc) from exc
    except ConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc


@router.get("/runs/{run_id}/trace", response_model=list[TraceEntry])
async def get_trace(container: ContainerDep, tenant: TenantDep, run_id: str) -> list[TraceEntry]:
    try:
        return await container.runs.trace(tenant, run_id)
    except NotFoundError as exc:
        raise _not_found(exc) from exc


def _sse(event: RunEvent) -> str:
    return f"id: {event.id}\nevent: {event.type}\ndata: {json.dumps(event.model_dump(mode='json'))}\n\n"


@router.get("/runs/{run_id}/events")
async def stream_events(
    container: ContainerDep,
    tenant: TenantDep,
    run_id: str,
    last_event_id: Annotated[str | None, Header()] = None,
) -> StreamingResponse:
    """Server-Sent Events for one run. Replays history, then streams live events
    until the run reaches a terminal state. Reconnect with ``Last-Event-ID``."""
    try:
        await container.runs.get_run(tenant, run_id)  # tenant check before streaming
    except NotFoundError as exc:
        raise _not_found(exc) from exc

    async def gen() -> AsyncIterator[str]:
        yield "retry: 3000\n\n"
        async for event in container.events.subscribe(run_id, last_event_id):
            if event is None:
                # Idle: keep proxies from closing the connection, and stop if the run
                # ended while we were not looking (e.g. events expired).
                run = await container.store.get_run(run_id, tenant)
                if run is None or run.status.terminal:
                    return
                yield ": keep-alive\n\n"
                continue
            yield _sse(event)
            if event.type in TERMINAL_EVENTS:
                return

    return StreamingResponse(
        gen(), media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/reports", response_model=list[Report])
async def list_reports(
    container: ContainerDep, tenant: TenantDep, limit: Annotated[int, Query(ge=1, le=200)] = 50
) -> list[Report]:
    return await container.runs.list_reports(tenant, limit)


@router.get("/tools")
async def list_tools(container: ContainerDep, tenant: TenantDep) -> list[dict[str, object]]:
    return [
        {**d, "requires_approval": container.tools.requires_approval(str(d["name"]))}
        for d in container.tools.api_definitions()
    ]
