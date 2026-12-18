"""PostgreSQL run store (asyncpg).

* The run checkpoint is a JSONB document; status/lease/cancel/version are real
  columns so they can be indexed and updated out-of-band.
* ``save_run`` is ``UPDATE ... WHERE id = $1 AND version = $2`` - optimistic
  concurrency without holding row locks across slow LLM calls.
* Tool results and reports use ``ON CONFLICT DO NOTHING`` for idempotency.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import asyncpg

from app.domain import Report, Run, RunStatus, StaleRunError, ToolOutcome

MIGRATIONS = Path(__file__).resolve().parents[2] / "migrations"

_DOC_EXCLUDE = {"cancel_requested", "lease_owner", "lease_expires_at", "version"}


def _row_to_run(r: asyncpg.Record) -> Run:
    doc: dict[str, Any] = json.loads(r["doc"])
    doc.update(
        version=r["version"],
        status=r["status"],
        cancel_requested=r["cancel_requested"],
        lease_owner=r["lease_owner"],
        lease_expires_at=r["lease_expires_at"],
        updated_at=r["updated_at"],
    )
    return Run.model_validate(doc)


def _doc(run: Run) -> str:
    return run.model_dump_json(exclude=_DOC_EXCLUDE)


class PostgresRunStore:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None

    @property
    def pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("PostgresRunStore.start() was not called")
        return self._pool

    async def start(self) -> None:
        self._pool = await asyncpg.create_pool(self._dsn, min_size=1, max_size=20)
        async with self.pool.acquire() as conn:
            for path in sorted(MIGRATIONS.glob("*.sql")):
                await conn.execute(path.read_text(encoding="utf-8"))

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()

    async def ping(self) -> bool:
        try:
            return bool(await self.pool.fetchval("SELECT 1"))
        except Exception:  # noqa: BLE001
            return False

    async def create_run(self, run: Run) -> tuple[Run, bool]:
        row = await self.pool.fetchrow(
            """
            INSERT INTO runs (id, tenant_id, status, version, client_request_id, doc, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $7)
            ON CONFLICT (tenant_id, client_request_id) WHERE client_request_id IS NOT NULL DO NOTHING
            RETURNING *
            """,
            run.id, run.tenant_id, run.status.value, run.version, run.client_request_id,
            _doc(run), run.created_at,
        )
        if row is not None:
            return _row_to_run(row), True
        existing = await self.pool.fetchrow(
            "SELECT * FROM runs WHERE tenant_id = $1 AND client_request_id = $2",
            run.tenant_id, run.client_request_id,
        )
        if existing is None:  # pragma: no cover - conflict row deleted concurrently
            raise RuntimeError("idempotent create conflict without existing row")
        return _row_to_run(existing), False

    async def get_run(self, run_id: str, tenant_id: str | None = None) -> Run | None:
        if tenant_id is None:
            row = await self.pool.fetchrow("SELECT * FROM runs WHERE id = $1", run_id)
        else:
            row = await self.pool.fetchrow(
                "SELECT * FROM runs WHERE id = $1 AND tenant_id = $2", run_id, tenant_id
            )
        return _row_to_run(row) if row else None

    async def list_runs(self, tenant_id: str, limit: int = 50, status: RunStatus | None = None) -> list[Run]:
        rows = await self.pool.fetch(
            """
            SELECT * FROM runs WHERE tenant_id = $1 AND ($2::text IS NULL OR status = $2)
            ORDER BY created_at DESC LIMIT $3
            """,
            tenant_id, status.value if status else None, limit,
        )
        return [_row_to_run(r) for r in rows]

    async def save_run(self, run: Run) -> Run:
        now = time.time()
        row = await self.pool.fetchrow(
            """
            UPDATE runs SET
                doc = $3::jsonb, status = $4, version = version + 1,
                lease_owner = $5,
                lease_expires_at = CASE WHEN lease_owner = $5
                    THEN GREATEST(lease_expires_at, $6) ELSE $6 END,
                updated_at = $7
            WHERE id = $1 AND version = $2
            RETURNING *
            """,
            run.id, run.version, _doc(run), run.status.value, run.lease_owner,
            run.lease_expires_at, now,
        )
        if row is None:
            raise StaleRunError(run.id)
        return _row_to_run(row)

    async def request_cancel(self, run_id: str) -> None:
        await self.pool.execute("UPDATE runs SET cancel_requested = TRUE WHERE id = $1", run_id)

    async def renew_lease(self, run_id: str, owner: str, expires_at: float) -> bool:
        result: str = await self.pool.execute(
            "UPDATE runs SET lease_expires_at = $3 WHERE id = $1 AND lease_owner = $2",
            run_id, owner, expires_at,
        )
        return result.endswith(" 1")

    async def find_stale_runs(self, now: float, updated_before: float, limit: int = 100) -> list[str]:
        rows = await self.pool.fetch(
            """
            SELECT id FROM runs
            WHERE status IN ('queued', 'running')
              AND (lease_expires_at IS NULL OR lease_expires_at < $1)
              AND updated_at < $2
            ORDER BY updated_at LIMIT $3
            """,
            now, updated_before, limit,
        )
        return [r["id"] for r in rows]

    async def get_tool_result(self, key: str) -> ToolOutcome | None:
        raw = await self.pool.fetchval("SELECT outcome FROM tool_results WHERE key = $1", key)
        return ToolOutcome.model_validate_json(raw) if raw else None

    async def save_tool_result(self, key: str, run_id: str, outcome: ToolOutcome) -> None:
        await self.pool.execute(
            "INSERT INTO tool_results (key, run_id, outcome) VALUES ($1, $2, $3::jsonb) "
            "ON CONFLICT (key) DO NOTHING",
            key, run_id, outcome.model_dump_json(),
        )

    async def put_report(self, report: Report) -> tuple[Report, bool]:
        row = await self.pool.fetchrow(
            """
            INSERT INTO reports (id, tenant_id, run_id, idempotency_key, title, body, created_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (idempotency_key) DO NOTHING RETURNING id
            """,
            report.id, report.tenant_id, report.run_id, report.idempotency_key,
            report.title, report.body, report.created_at,
        )
        if row is not None:
            return report, True
        existing = await self.pool.fetchrow(
            "SELECT * FROM reports WHERE idempotency_key = $1", report.idempotency_key
        )
        return Report.model_validate(dict(existing)) if existing else report, False

    async def list_reports(self, tenant_id: str, limit: int = 50) -> list[Report]:
        rows = await self.pool.fetch(
            "SELECT * FROM reports WHERE tenant_id = $1 ORDER BY created_at DESC LIMIT $2", tenant_id, limit
        )
        return [Report.model_validate(dict(r)) for r in rows]
