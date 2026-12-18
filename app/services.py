"""Use-cases behind the HTTP API: create, inspect, approve and cancel runs.

Every method takes the caller's ``tenant_id`` (resolved server-side from the API
key) and every store read is tenant-scoped, so one tenant can never observe or
act on another tenant's runs - a foreign run id is indistinguishable from a
missing one (404, not 403).
"""

from __future__ import annotations

import time

import structlog

from app.config import Settings
from app.domain import (
    ApprovalDecision,
    ApprovalRequest,
    Budgets,
    CreateRunRequest,
    Report,
    Run,
    RunEvent,
    RunJob,
    RunStatus,
    StaleRunError,
    TraceEntry,
)
from app.infra import EventBus, JobQueue
from app.observability import APPROVALS, RESUMES, RUNS
from app.store.base import RunStore

log = structlog.get_logger()


class NotFoundError(Exception):
    pass


class ConflictError(Exception):
    pass


class RunService:
    def __init__(self, settings: Settings, store: RunStore, queue: JobQueue, events: EventBus, model: str) -> None:
        self._settings = settings
        self._store = store
        self._queue = queue
        self._events = events
        self._model = model

    def budgets_for(self, req: CreateRunRequest) -> Budgets:
        s = self._settings
        return Budgets(
            max_steps=min(req.max_steps or s.max_steps, s.max_steps),
            max_total_tokens=min(req.max_total_tokens or s.max_total_tokens, s.max_total_tokens),
            timeout_seconds=min(req.timeout_seconds or s.run_timeout_seconds, s.run_timeout_seconds),
        )

    async def create_run(
        self, tenant_id: str, req: CreateRunRequest, client_request_id: str | None = None
    ) -> tuple[Run, bool]:
        run = Run(
            tenant_id=tenant_id,
            task=req.task,
            model=self._model,
            budgets=self.budgets_for(req),
            client_request_id=client_request_id,
            metadata=req.metadata,
            messages=[{"role": "user", "content": req.task}],
        )
        stored, created = await self._store.create_run(run)
        if created:
            RUNS.labels(RunStatus.QUEUED.value).inc()
            await self._events.publish(RunEvent(run_id=stored.id, type="run.queued", data={"task": req.task}))
            await self._queue.enqueue(RunJob(run_id=stored.id))
            log.info("run_created", run_id=stored.id, tenant=tenant_id)
        return stored, created

    async def get_run(self, tenant_id: str, run_id: str) -> Run:
        run = await self._store.get_run(run_id, tenant_id)
        if run is None:
            raise NotFoundError(run_id)
        return run

    async def list_runs(self, tenant_id: str, limit: int, status: RunStatus | None) -> list[Run]:
        return await self._store.list_runs(tenant_id, limit, status)

    async def trace(self, tenant_id: str, run_id: str) -> list[TraceEntry]:
        return (await self.get_run(tenant_id, run_id)).trace

    async def list_reports(self, tenant_id: str, limit: int = 50) -> list[Report]:
        return await self._store.list_reports(tenant_id, limit)

    async def decide(self, tenant_id: str, run_id: str, req: ApprovalRequest, decided_by: str) -> Run:
        """Record a human decision. When no pending call is left undecided the run
        is re-queued and a worker resumes it from its checkpoint."""
        for _ in range(3):  # optimistic-concurrency retry
            run = await self.get_run(tenant_id, run_id)
            if run.status != RunStatus.AWAITING_APPROVAL:
                raise ConflictError(f"run is {run.status.value}, not awaiting_approval")
            pending = {c.tool_use_id for c in run.pending_approvals}
            targets = [req.tool_use_id] if req.tool_use_id else sorted(pending)
            unknown = [t for t in targets if t not in pending]
            if unknown:
                raise NotFoundError(f"no pending approval for tool_use_id {unknown[0]}")
            for tool_use_id in targets:
                run.approval_decisions[tool_use_id] = ApprovalDecision(
                    approved=req.approved, reason=req.reason, decided_by=decided_by, decided_at=time.time()
                )
            ready = pending.issubset(run.approval_decisions)
            if ready:
                run.status = RunStatus.QUEUED
            try:
                run = await self._store.save_run(run)
            except StaleRunError:
                continue
            decision = "approved" if req.approved else "rejected"
            APPROVALS.labels(decision).inc(len(targets))
            await self._events.publish(RunEvent(
                run_id=run.id, type="approval.decided",
                data={"tool_use_ids": targets, "decision": decision, "reason": req.reason, "by": decided_by},
            ))
            if ready:
                RESUMES.labels("approval").inc()
                await self._queue.enqueue(RunJob(run_id=run.id))
            return run
        raise ConflictError("concurrent modification, retry")

    async def cancel(self, tenant_id: str, run_id: str) -> Run:
        for _ in range(3):
            run = await self.get_run(tenant_id, run_id)
            if run.status.terminal:
                raise ConflictError(f"run already {run.status.value}")
            if run.status == RunStatus.RUNNING:
                # A worker owns it: raise the out-of-band flag; the worker stops at
                # its next step boundary and records the cancellation itself.
                await self._store.request_cancel(run_id)
                run.cancel_requested = True
                return run
            run.status = RunStatus.CANCELLED
            run.error = "cancelled by user"
            run.pending_approvals = []
            try:
                run = await self._store.save_run(run)
            except StaleRunError:
                continue  # e.g. a worker just claimed it; retry takes the RUNNING path
            RUNS.labels(RunStatus.CANCELLED.value).inc()
            await self._events.publish(RunEvent(run_id=run.id, type="run.cancelled", data={"error": run.error}))
            return run
        raise ConflictError("concurrent modification, retry")

    async def recover_stale_runs(self, now: float | None = None) -> int:
        """Re-enqueue runs whose queue message may have been lost (e.g. the
        in-memory queue died with its process). Duplicates are harmless: the lease
        and CAS checkpoint guarantee a single active executor."""
        now = now or time.time()
        ids = await self._store.find_stale_runs(now, updated_before=now - 2 * self._settings.lease_ttl_seconds)
        for run_id in ids:
            await self._queue.enqueue(RunJob(run_id=run_id))
        if ids:
            RESUMES.labels("sweeper").inc(len(ids))
            log.info("stale_runs_requeued", count=len(ids))
        return len(ids)
