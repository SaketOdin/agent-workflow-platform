"""In-memory run store for tests, evals and single-process demos.

Runs are stored as deep copies so callers can never mutate stored state without
going through ``save_run`` - this keeps CAS semantics identical to Postgres.
"""

from __future__ import annotations

import asyncio
import time

from app.domain import Report, Run, RunStatus, StaleRunError, ToolOutcome


class MemoryRunStore:
    def __init__(self) -> None:
        self._runs: dict[str, Run] = {}
        self._client_ids: dict[tuple[str, str], str] = {}
        self._tool_results: dict[str, ToolOutcome] = {}
        self._reports: dict[str, Report] = {}
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def ping(self) -> bool:
        return True

    async def create_run(self, run: Run) -> tuple[Run, bool]:
        async with self._lock:
            if run.client_request_id:
                existing = self._client_ids.get((run.tenant_id, run.client_request_id))
                if existing:
                    return self._runs[existing].model_copy(deep=True), False
                self._client_ids[(run.tenant_id, run.client_request_id)] = run.id
            self._runs[run.id] = run.model_copy(deep=True)
            return run.model_copy(deep=True), True

    async def get_run(self, run_id: str, tenant_id: str | None = None) -> Run | None:
        run = self._runs.get(run_id)
        if run is None or (tenant_id is not None and run.tenant_id != tenant_id):
            return None
        return run.model_copy(deep=True)

    async def list_runs(self, tenant_id: str, limit: int = 50, status: RunStatus | None = None) -> list[Run]:
        runs = [
            r for r in self._runs.values() if r.tenant_id == tenant_id and (status is None or r.status == status)
        ]
        runs.sort(key=lambda r: r.created_at, reverse=True)
        return [r.model_copy(deep=True) for r in runs[:limit]]

    async def save_run(self, run: Run) -> Run:
        async with self._lock:
            current = self._runs.get(run.id)
            if current is None or current.version != run.version:
                raise StaleRunError(run.id)
            stored = run.model_copy(deep=True)
            stored.version = run.version + 1
            stored.updated_at = time.time()
            # Out-of-band fields: never cleared by a worker's stale copy.
            stored.cancel_requested = run.cancel_requested or current.cancel_requested
            if current.lease_owner == run.lease_owner and current.lease_expires_at and run.lease_expires_at:
                stored.lease_expires_at = max(current.lease_expires_at, run.lease_expires_at)
            self._runs[run.id] = stored
            return stored.model_copy(deep=True)

    async def request_cancel(self, run_id: str) -> None:
        if run_id in self._runs:
            self._runs[run_id].cancel_requested = True

    async def renew_lease(self, run_id: str, owner: str, expires_at: float) -> bool:
        run = self._runs.get(run_id)
        if run is None or run.lease_owner != owner:
            return False
        run.lease_expires_at = expires_at
        return True

    async def find_stale_runs(self, now: float, updated_before: float, limit: int = 100) -> list[str]:
        return [
            r.id
            for r in self._runs.values()
            if r.status in (RunStatus.QUEUED, RunStatus.RUNNING)
            and (r.lease_expires_at is None or r.lease_expires_at < now)
            and r.updated_at < updated_before
        ][:limit]

    async def get_tool_result(self, key: str) -> ToolOutcome | None:
        outcome = self._tool_results.get(key)
        return outcome.model_copy() if outcome else None

    async def save_tool_result(self, key: str, run_id: str, outcome: ToolOutcome) -> None:
        self._tool_results.setdefault(key, outcome.model_copy())

    async def put_report(self, report: Report) -> tuple[Report, bool]:
        async with self._lock:
            existing = self._reports.get(report.idempotency_key)
            if existing:
                return existing.model_copy(), False
            self._reports[report.idempotency_key] = report.model_copy()
            return report, True

    async def list_reports(self, tenant_id: str, limit: int = 50) -> list[Report]:
        reports = [r for r in self._reports.values() if r.tenant_id == tenant_id]
        reports.sort(key=lambda r: r.created_at, reverse=True)
        return [r.model_copy() for r in reports[:limit]]
