"""Read-only SQL over a bundled SQLite sample dataset.

Model-written SQL is untrusted input. Four independent layers, any one of which
blocks a write:

1. Lexical gate: a single statement that starts with ``SELECT`` or ``WITH``.
2. ``sqlite3`` authorizer: only SELECT/READ/FUNCTION/RECURSIVE actions are allowed (blocks
   ``WITH ... DELETE``, ``ATTACH``, ``PRAGMA``) and ``load_extension`` is denied.
3. ``PRAGMA query_only = ON`` on the connection.
4. The database is an in-memory copy, rebuilt from ``data/sales_seed.sql`` - even a
   bypass could not touch anything persistent.

Runaway queries (e.g. an unbounded recursive CTE) are aborted by a progress
handler after ``timeout_seconds``; result rows are capped.
"""

from __future__ import annotations

import asyncio
import json
import re
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, ClassVar

from pydantic import Field

from app.tools.base import ToolArgs, ToolContext, ToolError, ToolPolicy

SEED_FILE = Path(__file__).resolve().parent / "data" / "sales_seed.sql"

SCHEMA_DOC = (
    "products(id, name, category, unit_price); "
    "customers(id, name, region, segment); "
    "orders(id, customer_id -> customers.id, product_id -> products.id, quantity, order_date 'YYYY-MM-DD'). "
    "Revenue = orders.quantity * products.unit_price. Regions: NA, EMEA, APAC, LATAM."
)

# SQLITE_RECURSIVE (33) permits WITH RECURSIVE; the progress handler bounds it.
_ALLOWED_ACTIONS = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION, 33}
_DENIED_FUNCTIONS = {"load_extension", "readfile", "writefile", "edit"}
_LEADING_COMMENTS = re.compile(r"^\s*(--[^\n]*\n|/\*.*?\*/)*\s*", re.DOTALL)


class SqlArgs(ToolArgs):
    query: str = Field(description="One read-only SQLite SELECT (or WITH ... SELECT) statement.")


def _authorizer(action: int, arg1: str | None, arg2: str | None, db: str | None, src: str | None) -> int:
    if action not in _ALLOWED_ACTIONS:
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_FUNCTION and (arg2 or "").lower() in _DENIED_FUNCTIONS:
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


def validate_read_only(query: str) -> str:
    body = _LEADING_COMMENTS.sub("", query).strip().rstrip(";").strip()
    if not body:
        raise ToolError("Empty query.")
    if ";" in body:
        raise ToolError("Only a single statement is allowed.")
    first = body.split(None, 1)[0].upper()
    if first not in ("SELECT", "WITH"):
        raise ToolError("Only read-only SELECT queries are allowed.")
    return body


class SqlQueryTool:
    name: ClassVar[str] = "query_sql"
    description: ClassVar[str] = (
        "Run a read-only SQL query (SQLite dialect) against the company sales database and get rows "
        f"back as JSON. Schema: {SCHEMA_DOC} Write, DDL and PRAGMA statements are rejected."
    )
    args_model: ClassVar[type[ToolArgs]] = SqlArgs
    policy: ClassVar[ToolPolicy] = ToolPolicy(timeout_seconds=5.0)

    def __init__(self, max_rows: int = 200, timeout_seconds: float = 2.0, seed_file: Path = SEED_FILE) -> None:
        self._max_rows = max_rows
        self._timeout = timeout_seconds
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(":memory:", check_same_thread=False)
        self._conn.executescript(seed_file.read_text(encoding="utf-8"))
        self._conn.execute("PRAGMA query_only = ON")
        self._conn.set_authorizer(_authorizer)

    def _query(self, sql: str) -> dict[str, Any]:
        deadline = time.monotonic() + self._timeout
        with self._lock:
            self._conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 10_000)
            try:
                cur = self._conn.execute(sql)
                rows = cur.fetchmany(self._max_rows + 1)
                columns = [d[0] for d in cur.description or []]
            except sqlite3.DatabaseError as exc:
                msg = str(exc)
                if "interrupted" in msg:
                    raise ToolError(f"Query exceeded the {self._timeout:g}s time limit.") from None
                if "not authorized" in msg or "prohibited" in msg or "readonly" in msg:
                    raise ToolError("Query rejected: only read-only access is permitted.") from None
                raise ToolError(f"SQL error: {msg}") from None
            finally:
                self._conn.set_progress_handler(None, 0)
        truncated = len(rows) > self._max_rows
        rows = rows[: self._max_rows]
        return {"columns": columns, "rows": [list(r) for r in rows], "row_count": len(rows), "truncated": truncated}

    async def run(self, args: SqlArgs, ctx: ToolContext) -> str:
        sql = validate_read_only(args.query)
        result = await asyncio.to_thread(self._query, sql)
        return json.dumps(result, default=str)
