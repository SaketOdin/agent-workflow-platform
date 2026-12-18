"""Run store port.

The store is the durability boundary of the platform. Three rules make crash
recovery correct (see docs/ARCHITECTURE.md §3.2):

1. ``save_run`` is a compare-and-swap on ``run.version`` - a worker holding a stale
   copy (e.g. one that was presumed dead and lost its lease) cannot overwrite newer
   progress; it gets ``StaleRunError`` and stops.
2. ``cancel_requested`` and the lease expiry are updated *outside* the version
   (``request_cancel`` / ``renew_lease``) so the API and the heartbeat never cause
   spurious CAS conflicts with the worker, and ``save_run`` never clears a cancel.
3. Tool results are recorded under their idempotency key *before* the checkpoint, so
   a replayed step reuses them instead of re-executing side effects.
"""

from __future__ import annotations

from typing import Protocol

from app.domain import Report, Run, RunStatus, ToolOutcome


class RunStore(Protocol):
    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def ping(self) -> bool: ...

    async def create_run(self, run: Run) -> tuple[Run, bool]:
        """Insert; if (tenant, client_request_id) already exists return (existing, False)."""
        ...

    async def get_run(self, run_id: str, tenant_id: str | None = None) -> Run | None:
        """Tenant-scoped when ``tenant_id`` is given (API); unscoped for workers."""
        ...

    async def list_runs(self, tenant_id: str, limit: int = 50, status: RunStatus | None = None) -> list[Run]: ...

    async def save_run(self, run: Run) -> Run:
        """CAS on ``run.version``; returns the stored run with ``version + 1``.

        Raises ``StaleRunError`` if the stored version differs.
        """
        ...

    async def request_cancel(self, run_id: str) -> None: ...
    async def renew_lease(self, run_id: str, owner: str, expires_at: float) -> bool: ...
    async def find_stale_runs(self, now: float, updated_before: float, limit: int = 100) -> list[str]:
        """Runs in ``queued``/``running`` whose lease is expired (or absent) and that
        have not been checkpointed since ``updated_before``: candidates to re-enqueue
        if their queue message was lost."""
        ...

    async def get_tool_result(self, key: str) -> ToolOutcome | None: ...
    async def save_tool_result(self, key: str, run_id: str, outcome: ToolOutcome) -> None: ...

    async def put_report(self, report: Report) -> tuple[Report, bool]: ...
    async def list_reports(self, tenant_id: str, limit: int = 50) -> list[Report]: ...
