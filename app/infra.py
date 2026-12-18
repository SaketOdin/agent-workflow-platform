"""Job queue and run-event bus - each with an in-memory and a Redis backend.

* ``JobQueue``: Redis Streams consumer group gives at-least-once delivery and
  ``XAUTOCLAIM`` recovery of jobs held by crashed workers. Jobs carry only a run id;
  all state lives in the run store, so a redelivered job simply resumes from the
  latest checkpoint.
* ``EventBus``: an append-only per-run log of events that backs the SSE endpoint.
  Each event has an id, so a reconnecting client sends ``Last-Event-ID`` and
  receives only what it missed. Redis Streams make it work across API replicas
  (the worker that produces events is rarely the replica serving the SSE client).
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import AsyncIterator
from typing import Any, Protocol

from redis.asyncio import Redis

from app.domain import RunEvent, RunJob

# ----------------------------------------------------------------------------- queue


class JobQueue(Protocol):
    async def enqueue(self, job: RunJob) -> None: ...
    async def consume(self, consumer: str, block_ms: int = 5000) -> tuple[str, RunJob] | None: ...
    async def ack(self, message_id: str) -> None: ...
    async def dead_letter(self, job: RunJob, error: str) -> None: ...


class MemoryQueue:
    def __init__(self) -> None:
        self._q: asyncio.Queue[RunJob] = asyncio.Queue()
        self._seq = 0
        self.dead: list[tuple[RunJob, str]] = []

    async def enqueue(self, job: RunJob) -> None:
        await self._q.put(job)

    async def consume(self, consumer: str, block_ms: int = 5000) -> tuple[str, RunJob] | None:
        try:
            job = await asyncio.wait_for(self._q.get(), timeout=block_ms / 1000)
        except TimeoutError:
            return None
        self._seq += 1
        return str(self._seq), job

    async def ack(self, message_id: str) -> None:
        return None

    async def dead_letter(self, job: RunJob, error: str) -> None:
        self.dead.append((job, error))

    def qsize(self) -> int:
        return self._q.qsize()


class RedisStreamQueue:
    """Redis Streams with a consumer group: at-least-once delivery, horizontal
    scaling of workers, and a dead-letter stream for poison messages."""

    STREAM = "awp:runs:jobs"
    DLQ = "awp:runs:dead"
    GROUP = "awp-workers"

    def __init__(self, redis: Redis, claim_idle_ms: int = 120_000) -> None:
        self._r = redis
        self._claim_idle_ms = claim_idle_ms
        self._group_ready = False

    async def _ensure_group(self) -> None:
        if self._group_ready:
            return
        try:
            await self._r.xgroup_create(self.STREAM, self.GROUP, id="0", mkstream=True)
        except Exception as exc:  # BUSYGROUP: already exists
            if "BUSYGROUP" not in str(exc):
                raise
        self._group_ready = True

    async def enqueue(self, job: RunJob) -> None:
        await self._ensure_group()
        await self._r.xadd(self.STREAM, {"job": job.model_dump_json()}, maxlen=100_000)

    async def consume(self, consumer: str, block_ms: int = 5000) -> tuple[str, RunJob] | None:
        await self._ensure_group()
        # First reclaim jobs a crashed worker left un-acked for longer than the
        # claim timeout (which is deliberately longer than the run lease TTL).
        claimed: Any = await self._r.xautoclaim(
            self.STREAM, self.GROUP, consumer, min_idle_time=self._claim_idle_ms, count=1
        )
        messages: Any = claimed[1] if claimed and claimed[1] else None
        if not messages:
            resp: Any = await self._r.xreadgroup(
                self.GROUP, consumer, {self.STREAM: ">"}, count=1, block=block_ms
            )
            if not resp:
                return None
            messages = resp[0][1]
        msg_id, fields = messages[0]
        msg_id = msg_id.decode() if isinstance(msg_id, bytes) else msg_id
        raw = fields.get(b"job") or fields.get("job")
        return msg_id, RunJob.model_validate_json(raw)

    async def ack(self, message_id: str) -> None:
        await self._r.xack(self.STREAM, self.GROUP, message_id)

    async def dead_letter(self, job: RunJob, error: str) -> None:
        await self._r.xadd(self.DLQ, {"job": job.model_dump_json(), "error": error[:2000]})


# ------------------------------------------------------------------------ event bus


class EventBus(Protocol):
    async def publish(self, event: RunEvent) -> RunEvent: ...

    def subscribe(
        self, run_id: str, last_id: str | None = None, idle_timeout: float = 15.0
    ) -> AsyncIterator[RunEvent | None]:
        """Yield events after ``last_id`` (history first, then live). Yields ``None``
        after ``idle_timeout`` seconds without events so callers can send keep-alives."""
        ...


class MemoryEventBus:
    def __init__(self) -> None:
        self._events: dict[str, list[RunEvent]] = defaultdict(list)
        self._cond: asyncio.Condition | None = None

    def _condition(self) -> asyncio.Condition:
        if self._cond is None:  # created lazily inside the running loop
            self._cond = asyncio.Condition()
        return self._cond

    async def publish(self, event: RunEvent) -> RunEvent:
        cond = self._condition()
        async with cond:
            log = self._events[event.run_id]
            event = event.model_copy(update={"id": str(len(log) + 1)})
            log.append(event)
            cond.notify_all()
        return event

    def history(self, run_id: str) -> list[RunEvent]:
        return list(self._events.get(run_id, []))

    async def subscribe(
        self, run_id: str, last_id: str | None = None, idle_timeout: float = 15.0
    ) -> AsyncIterator[RunEvent | None]:
        position = int(last_id) if last_id and last_id.isdigit() else 0
        cond = self._condition()
        while True:
            log = self._events.get(run_id, [])
            if position < len(log):
                for event in log[position:]:
                    position += 1
                    yield event
                continue
            async with cond:
                if position >= len(self._events.get(run_id, [])):
                    try:
                        await asyncio.wait_for(cond.wait(), timeout=idle_timeout)
                    except TimeoutError:
                        yield None


class RedisEventBus:
    """One Redis Stream per run (``awp:events:{run_id}``), capped and expiring."""

    def __init__(self, redis: Redis, maxlen: int = 2_000, ttl_seconds: int = 86_400) -> None:
        self._r = redis
        self._maxlen = maxlen
        self._ttl = ttl_seconds

    @staticmethod
    def _key(run_id: str) -> str:
        return f"awp:events:{run_id}"

    async def publish(self, event: RunEvent) -> RunEvent:
        key = self._key(event.run_id)
        event_id = await self._r.xadd(key, {"event": event.model_dump_json()}, maxlen=self._maxlen)
        await self._r.expire(key, self._ttl)
        return event.model_copy(update={"id": event_id.decode() if isinstance(event_id, bytes) else event_id})

    async def subscribe(
        self, run_id: str, last_id: str | None = None, idle_timeout: float = 15.0
    ) -> AsyncIterator[RunEvent | None]:
        cursor = last_id or "0-0"
        key = self._key(run_id)
        while True:
            resp: Any = await self._r.xread({key: cursor}, count=100, block=int(idle_timeout * 1000))
            if not resp:
                yield None
                continue
            for msg_id, fields in resp[0][1]:
                cursor = msg_id.decode() if isinstance(msg_id, bytes) else msg_id
                raw = fields.get(b"event") or fields.get("event")
                try:
                    event = RunEvent.model_validate_json(raw)
                except ValueError:
                    continue  # skip a corrupt entry rather than kill the stream
                yield event.model_copy(update={"id": cursor})
