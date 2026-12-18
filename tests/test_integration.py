"""Integration tests against real Postgres and Redis.

Skipped unless AWP_INTEGRATION=1 (CI starts both as service containers; locally run
`docker compose up -d postgres redis` first).
"""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import AsyncIterator, Iterator

import pytest
from fastapi.testclient import TestClient
from redis.asyncio import Redis

from app.domain import ApprovalRequest, Budgets, Report, Run, RunEvent, RunJob, RunStatus, StaleRunError, ToolOutcome
from app.infra import RedisEventBus, RedisStreamQueue
from app.llm import ScriptedLLM, text_turn, tool_turn
from app.main import create_app
from app.store.postgres import PostgresRunStore
from tests.conftest import FakeClock, make_container, make_settings, start_run

pytestmark = pytest.mark.skipif(os.getenv("AWP_INTEGRATION") != "1", reason="set AWP_INTEGRATION=1 to run")

DB = os.getenv("AWP_DATABASE_URL", "postgresql://awp:awp@localhost:5432/awp")
REDIS = os.getenv("AWP_REDIS_URL", "redis://localhost:6379/15")


@pytest.fixture
async def pg() -> AsyncIterator[PostgresRunStore]:
    store = PostgresRunStore(DB)
    await store.start()
    yield store
    await store.close()


@pytest.fixture
async def redis() -> AsyncIterator[Redis]:
    r = Redis.from_url(REDIS)
    await r.flushdb()
    yield r
    await r.aclose()


def new_run(tenant: str, **kw: object) -> Run:
    return Run(tenant_id=tenant, task="t", model="m", budgets=Budgets(max_steps=3, max_total_tokens=10_000,
               timeout_seconds=60), messages=[{"role": "user", "content": "t"}], **kw)  # type: ignore[arg-type]


async def test_postgres_cas_cancel_and_lease(pg: PostgresRunStore) -> None:
    tenant = f"t-{uuid.uuid4().hex[:8]}"
    run, created = await pg.create_run(new_run(tenant))
    assert created and run.version == 0
    assert await pg.get_run(run.id, "someone-else") is None

    run.status, run.lease_owner, run.lease_expires_at = RunStatus.RUNNING, "w1", time.time() + 60
    saved = await pg.save_run(run)
    assert saved.version == 1 and saved.lease_owner == "w1"
    with pytest.raises(StaleRunError):
        await pg.save_run(run)  # still version 0

    await pg.request_cancel(run.id)
    saved.step = 1
    after = await pg.save_run(saved)  # worker's copy has cancel_requested=False
    assert after.cancel_requested is True and after.step == 1

    assert await pg.renew_lease(run.id, "w1", time.time() + 120)
    assert not await pg.renew_lease(run.id, "w2", time.time() + 120)
    now = time.time()
    assert run.id not in await pg.find_stale_runs(now, now + 1)
    assert run.id in await pg.find_stale_runs(now + 1_000, now + 1)


async def test_postgres_idempotency(pg: PostgresRunStore) -> None:
    tenant = f"t-{uuid.uuid4().hex[:8]}"
    first, _ = await pg.create_run(new_run(tenant, client_request_id="req-1"))
    second, created = await pg.create_run(new_run(tenant, client_request_id="req-1"))
    assert not created and first.id == second.id

    key = f"{first.id}:toolu_1"
    await pg.save_tool_result(key, first.id, ToolOutcome(content="one"))
    await pg.save_tool_result(key, first.id, ToolOutcome(content="two"))
    assert (await pg.get_tool_result(key)).content == "one"  # type: ignore[union-attr]

    report = Report(tenant_id=tenant, run_id=first.id, idempotency_key=key, title="T", body="B")
    _, created1 = await pg.put_report(report)
    _, created2 = await pg.put_report(report.model_copy(update={"id": "rpt_other"}))
    assert created1 and not created2
    assert len(await pg.list_reports(tenant)) == 1


async def test_crash_resume_on_postgres(pg: PostgresRunStore) -> None:
    class CrashingPg(PostgresRunStore):
        crash_next_after: int | None = None

        async def save_run(self, run: Run) -> Run:
            if self.crash_next_after is not None:
                if self.crash_next_after == 0:
                    self.crash_next_after = None
                    raise RuntimeError("simulated crash")
                self.crash_next_after -= 1
            return await super().save_run(run)

    store = CrashingPg(DB)
    await store.start()
    try:
        clock = FakeClock(time.time())
        report = ("send_report", {"title": "T", "body": "B"})
        c = make_container(llm=ScriptedLLM([tool_turn(report, turn=0), text_turn("sent", turn=1)]),
                           store=store, clock=clock)
        run = await c.runner.advance((await start_run(c, tenant="pg-crash")).id, "w1")
        assert run is not None and run.status == RunStatus.AWAITING_APPROVAL
        await c.runs.decide("pg-crash", run.id, ApprovalRequest(approved=True), "alice")
        store.crash_next_after = 1
        with pytest.raises(RuntimeError):
            await c.runner.advance(run.id, "w1")
        clock.advance(c.settings.lease_ttl_seconds + 1)
        run = await c.runner.advance(run.id, "w2")
        assert run is not None and run.status == RunStatus.SUCCEEDED
        reports = [r for r in await store.list_reports("pg-crash") if r.run_id == run.id]
        assert len(reports) == 1
        assert [t.idempotent_replay for t in run.trace if t.kind == "tool"] == [True]
    finally:
        await store.close()


async def test_redis_queue_redelivers_unacked_jobs(redis: Redis) -> None:
    q = RedisStreamQueue(redis, claim_idle_ms=0)
    await q.enqueue(RunJob(run_id="run_x"))
    first = await q.consume("worker-a", block_ms=500)
    assert first is not None and first[1].run_id == "run_x"
    # worker-a "crashes" without acking; worker-b reclaims the job.
    second = await q.consume("worker-b", block_ms=500)
    assert second is not None and second[0] == first[0]
    await q.ack(second[0])
    assert await q.consume("worker-c", block_ms=200) is None


async def test_redis_event_bus_replay_and_resume(redis: Redis) -> None:
    bus = RedisEventBus(redis)
    ids = [(await bus.publish(RunEvent(run_id="run_e", type=f"e{i}"))).id for i in range(3)]
    seen = []
    async for event in bus.subscribe("run_e", idle_timeout=0.2):
        if event is None:
            break
        seen.append(event.type)
    assert seen == ["e0", "e1", "e2"]
    async for event in bus.subscribe("run_e", last_id=ids[0], idle_timeout=0.2):
        assert event is not None and event.type == "e1"
        break


@pytest.fixture
def stack_client() -> Iterator[TestClient]:
    settings = make_settings(store_backend="postgres", events_backend="redis", queue_backend="memory",
                             database_url=DB, redis_url=REDIS)
    with TestClient(create_app(settings)) as c:
        yield c


def test_full_stack_postgres_redis(stack_client: TestClient) -> None:
    h = {"X-API-Key": "key-a"}
    assert stack_client.get("/readyz").json() == {"ready": True, "checks": {"store": True, "redis": True}}
    run = stack_client.post("/v1/runs", json={"task": "Regional sales revenue report"}, headers=h).json()

    def wait(statuses: set[str]) -> dict:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            body = stack_client.get(f"/v1/runs/{run['id']}", headers=h).json()
            if body["status"] in statuses:
                return body
            time.sleep(0.05)
        raise AssertionError(statuses)

    wait({"awaiting_approval"})
    stack_client.post(f"/v1/runs/{run['id']}/approvals", json={"approved": True}, headers=h)
    assert wait({"succeeded", "failed"})["status"] == "succeeded"
    with stack_client.stream("GET", f"/v1/runs/{run['id']}/events", headers=h) as resp:
        text = "".join(resp.iter_text())
    assert "event: run.awaiting_approval" in text and "event: run.succeeded" in text
