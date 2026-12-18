"""The durable agent loop: multi-step tool use, approvals, crash recovery, budgets."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from app.agent import RunLeasedError
from app.domain import ApprovalRequest, Run, RunStatus, TokenUsage
from app.infra import MemoryEventBus, MemoryQueue
from app.llm import LLMResponse, ScriptedLLM, ScriptedTurn, text_turn, tool_turn
from app.services import ConflictError
from app.store.memory import MemoryRunStore
from app.tools.report import SendReportTool
from tests.conftest import FakeClock, make_container, make_settings, start_run

REVENUE_SQL = "SELECT region, COUNT(*) AS n FROM customers GROUP BY region ORDER BY region"
REPORT = ("send_report", {"title": "Q report", "body": "EMEA leads with 315,230."})


def deliveries(container: Any) -> int:
    tool = container.tools.get("send_report")
    assert isinstance(tool, SendReportTool)
    return tool.deliveries


def event_types(container: Any, run_id: str) -> list[str]:
    bus = container.events
    assert isinstance(bus, MemoryEventBus)
    return [e.type for e in bus.history(run_id)]


# ---------------------------------------------------------------- core loop


async def test_multi_step_loop_with_parallel_tool_calls() -> None:
    turns = [
        tool_turn(("query_sql", {"query": REVENUE_SQL}), ("calculator", {"expression": "315230 / 794820 * 100"}),
                  turn=0, text="Querying and computing in parallel."),
        tool_turn(("calculator", {"expression": "2 + 2"}), turn=1),
        text_turn("EMEA is 39.7% of revenue.", turn=2),
    ]
    c = make_container(turns)
    run = await start_run(c)
    run = await c.runner.advance(run.id, "w1")
    assert run is not None
    assert run.status == RunStatus.SUCCEEDED
    assert run.result == "EMEA is 39.7% of revenue."
    assert run.step == 3

    # Assistant content (incl. thinking blocks + signatures) is stored unchanged.
    assert run.messages[1] == {"role": "assistant", "content": turns[0].content}
    # Both parallel results come back in ONE user message, in tool_use order.
    results = run.messages[2]["content"]
    assert [r["tool_use_id"] for r in results] == ["toolu_00_0", "toolu_00_1"]
    assert all(r["type"] == "tool_result" and "is_error" not in r for r in results)
    # Tool output is labelled as untrusted data.
    assert results[0]["content"].startswith('<tool_output tool="query_sql" trust="untrusted">')
    assert "39.66" in results[1]["content"]

    kinds = [(t.kind, t.name) for t in run.trace]
    # Parallel tools are traced in completion order, so compare that turn as a set.
    assert kinds[0] == ("llm", "scripted") and set(kinds[1:3]) == {("tool", "query_sql"), ("tool", "calculator")}
    assert kinds[3:] == [("llm", "scripted"), ("tool", "calculator"), ("llm", "scripted")]
    assert run.usage.total == 3 * 1_200 and run.cost_usd > 0
    assert event_types(c, run.id)[-1] == "run.succeeded"


async def test_tool_error_is_returned_to_model_and_run_continues() -> None:
    llm = ScriptedLLM([
        tool_turn(("query_sql", {"query": "DELETE FROM orders"}), turn=0),
        text_turn("I can only read data.", turn=1),
    ])
    c = make_container(llm=llm)
    run = await c.runner.advance((await start_run(c)).id, "w1")
    assert run is not None and run.status == RunStatus.SUCCEEDED
    result = run.messages[2]["content"][0]
    assert result["is_error"] is True and "SELECT" in result["content"]
    # The model saw the error on its next call.
    assert llm.requests[1][-1]["content"][0]["is_error"] is True
    assert run.trace[1].is_error


async def test_unknown_tool_returns_error_result() -> None:
    c = make_container([tool_turn(("rm_rf", {}), turn=0), text_turn("ok", turn=1)])
    run = await c.runner.advance((await start_run(c)).id, "w1")
    assert run is not None and run.status == RunStatus.SUCCEEDED
    assert run.messages[2]["content"][0]["content"] == "Unknown tool 'rm_rf'."


async def test_refusal_fails_the_run() -> None:
    class RefusingLLM(ScriptedLLM):
        async def complete(self, **kw: Any) -> LLMResponse:
            return LLMResponse(content=[], stop_reason="refusal", usage=TokenUsage(input_tokens=10),
                               model="m", refusal_category="cyber")

    c = make_container(llm=RefusingLLM([]))
    run = await c.runner.advance((await start_run(c)).id, "w1")
    assert run is not None and run.status == RunStatus.FAILED and run.error == "refusal: cyber"


async def test_truncated_tool_turn_is_not_executed() -> None:
    truncated = tool_turn(REPORT, turn=0)
    truncated.stop_reason = "max_tokens"
    c = make_container([truncated, text_turn("retrying later", turn=1)])
    run = await c.runner.advance((await start_run(c)).id, "w1")
    assert run is not None and run.status == RunStatus.SUCCEEDED
    assert run.messages[2]["content"][0]["is_error"] is True
    assert deliveries(c) == 0  # never executed, and never asked for approval


# --------------------------------------------------------- human in the loop


async def test_approval_pauses_then_approve_resumes() -> None:
    c = make_container([tool_turn(REPORT, turn=0), text_turn("Report sent.", turn=1)])
    run = await start_run(c)
    run = await c.runner.advance(run.id, "w1")
    assert run is not None
    assert run.status == RunStatus.AWAITING_APPROVAL
    assert [p.name for p in run.pending_approvals] == ["send_report"]
    assert run.lease_owner is None and deliveries(c) == 0

    # A redelivered job for a paused run is a no-op.
    assert (await c.runner.advance(run.id, "w2")).status == RunStatus.AWAITING_APPROVAL  # type: ignore[union-attr]

    run = await c.runs.decide("tenant-a", run.id, ApprovalRequest(approved=True), decided_by="alice")
    assert run.status == RunStatus.QUEUED
    assert isinstance(c.queue, MemoryQueue) and c.queue.qsize() == 2  # create + resume

    run = await c.runner.advance(run.id, "w2")
    assert run is not None and run.status == RunStatus.SUCCEEDED
    assert deliveries(c) == 1
    reports = await c.store.list_reports("tenant-a")
    assert [r.title for r in reports] == ["Q report"]
    tool_trace = [t for t in run.trace if t.kind == "tool"]
    assert tool_trace[0].approval == "approved"
    assert "approval.decided" in event_types(c, run.id)


async def test_reject_returns_error_result_and_model_adapts() -> None:
    llm = ScriptedLLM([tool_turn(REPORT, turn=0), text_turn("Understood, not sending.", turn=1)])
    c = make_container(llm=llm)
    run = await c.runner.advance((await start_run(c)).id, "w1")
    assert run is not None
    await c.runs.decide("tenant-a", run.id, ApprovalRequest(approved=False, reason="numbers unverified"), "bob")
    run = await c.runner.advance(run.id, "w1")
    assert run is not None and run.status == RunStatus.SUCCEEDED
    assert deliveries(c) == 0 and await c.store.list_reports("tenant-a") == []
    rejection = llm.requests[-1][-1]["content"][0]
    assert rejection["is_error"] is True
    assert "numbers unverified" in rejection["content"] and "NOT performed" in rejection["content"]


async def test_mixed_batch_waits_for_approval_before_running_anything() -> None:
    c = make_container([
        tool_turn(("calculator", {"expression": "1 + 1"}), REPORT, turn=0),
        text_turn("done", turn=1),
    ])
    run = await c.runner.advance((await start_run(c)).id, "w1")
    assert run is not None and run.status == RunStatus.AWAITING_APPROVAL
    assert [p.name for p in run.pending_approvals] == ["send_report"]
    assert not [t for t in run.trace if t.kind == "tool"]  # nothing executed yet

    with pytest.raises(Exception, match="no pending approval"):
        await c.runs.decide("tenant-a", run.id, ApprovalRequest(approved=True, tool_use_id="toolu_00_0"), "x")
    await c.runs.decide("tenant-a", run.id, ApprovalRequest(approved=True, tool_use_id="toolu_00_1"), "x")
    run = await c.runner.advance(run.id, "w1")
    assert run is not None and run.status == RunStatus.SUCCEEDED
    assert len(run.messages[2]["content"]) == 2  # both results in one message


async def test_decide_requires_awaiting_status() -> None:
    c = make_container([text_turn("hi")])
    run = await start_run(c)
    with pytest.raises(ConflictError):
        await c.runs.decide("tenant-a", run.id, ApprovalRequest(approved=True), "x")


# ------------------------------------------------------------ durability


class SimulatedCrash(Exception):
    """Stands in for SIGKILL / OOM / node loss between two persistence calls."""


class CrashingStore(MemoryRunStore):
    def __init__(self) -> None:
        super().__init__()
        self.crash_after_saves: int | None = None

    async def save_run(self, run: Run) -> Run:
        if self.crash_after_saves is not None:
            if self.crash_after_saves == 0:
                self.crash_after_saves = None
                raise SimulatedCrash("worker died before checkpoint")
            self.crash_after_saves -= 1
        return await super().save_run(run)


async def test_crash_after_side_effect_resumes_without_re_executing() -> None:
    clock = FakeClock()
    store = CrashingStore()
    settings = make_settings(lease_ttl_seconds=60)
    c = make_container([tool_turn(REPORT, turn=0), text_turn("Report sent.", turn=1)],
                       store=store, settings=settings, clock=clock)
    run = await c.runner.advance((await start_run(c)).id, "worker-1")
    assert run is not None
    await c.runs.decide("tenant-a", run.id, ApprovalRequest(approved=True), "alice")

    # worker-1 claims the run (save #1), executes send_report, then dies before
    # the checkpoint that would record the tool results (save #2).
    store.crash_after_saves = 1
    with pytest.raises(SimulatedCrash):
        await c.runner.advance(run.id, "worker-1")
    assert deliveries(c) == 1
    stuck = await store.get_run(run.id)
    assert stuck is not None and stuck.status == RunStatus.RUNNING and stuck.lease_owner == "worker-1"

    # While worker-1's lease is live nobody else may run it...
    with pytest.raises(RunLeasedError):
        await c.runner.advance(run.id, "worker-2")

    # ...once it expires, worker-2 resumes from the last checkpoint.
    clock.advance(61)
    run = await c.runner.advance(run.id, "worker-2")
    assert run is not None and run.status == RunStatus.SUCCEEDED
    assert deliveries(c) == 1, "side effect must not run twice"
    replays = [t for t in run.trace if t.kind == "tool"]
    assert [t.idempotent_replay for t in replays] == [True]
    assert len(await store.list_reports("tenant-a")) == 1


async def test_crash_after_llm_call_replays_the_step() -> None:
    clock = FakeClock()
    store = CrashingStore()
    llm = ScriptedLLM([tool_turn(("calculator", {"expression": "6*7"}), turn=0), text_turn("42", turn=1)])
    c = make_container(llm=llm, store=store, clock=clock)
    run = await start_run(c)
    store.crash_after_saves = 1  # claim succeeds, checkpoint after the LLM call dies
    with pytest.raises(SimulatedCrash):
        await c.runner.advance(run.id, "worker-1")
    clock.advance(c.settings.lease_ttl_seconds + 1)
    run = await c.runner.advance(run.id, "worker-2")
    assert run is not None and run.status == RunStatus.SUCCEEDED and run.result == "42"
    assert llm.calls == 3  # the lost turn was re-requested once; state-driven replay
    assert run.step == 2


async def test_stale_worker_cannot_overwrite_newer_checkpoint() -> None:
    from app.domain import StaleRunError

    c = make_container([text_turn("hi")])
    run = await start_run(c)
    stale_copy = await c.store.get_run(run.id)
    await c.runner.advance(run.id, "w1")
    assert stale_copy is not None
    stale_copy.status = RunStatus.FAILED
    with pytest.raises(StaleRunError):
        await c.store.save_run(stale_copy)
    assert (await c.store.get_run(run.id)).status == RunStatus.SUCCEEDED  # type: ignore[union-attr]


async def test_sweeper_requeues_orphaned_runs() -> None:
    c = make_container([text_turn("hi")])
    run = await start_run(c)
    assert isinstance(c.queue, MemoryQueue)
    while c.queue.qsize():  # simulate the in-memory queue being lost in a restart
        await c.queue.consume("x", block_ms=10)
    assert await c.runs.recover_stale_runs(now=run.created_at + 10_000) == 1
    item = await c.queue.consume("x", block_ms=10)
    assert item is not None and item[1].run_id == run.id


async def test_idempotent_create() -> None:
    from app.domain import CreateRunRequest

    c = make_container([text_turn("hi")])
    req = CreateRunRequest(task="same task")
    first, created1 = await c.runs.create_run("tenant-a", req, "req-1")
    second, created2 = await c.runs.create_run("tenant-a", req, "req-1")
    third, _ = await c.runs.create_run("tenant-b", req, "req-1")
    assert created1 and not created2 and first.id == second.id != third.id


# ------------------------------------------------------------------ budgets


def looping_turns(n: int = 20) -> list[ScriptedTurn]:
    return [tool_turn(("calculator", {"expression": f"{i} + 1"}), turn=i) for i in range(n)]


async def test_max_steps_budget() -> None:
    c = make_container(looping_turns())
    run = await c.runner.advance((await start_run(c, max_steps=3)).id, "w1")
    assert run is not None and run.status == RunStatus.FAILED
    assert run.error is not None and run.error.startswith("max_steps") and run.step == 3


async def test_token_budget() -> None:
    c = make_container(looping_turns())
    run = await c.runner.advance((await start_run(c, max_total_tokens=2_000)).id, "w1")
    assert run is not None and run.status == RunStatus.FAILED
    assert run.error is not None and run.error.startswith("max_total_tokens") and run.step == 2


async def test_request_cannot_exceed_server_budget() -> None:
    c = make_container([text_turn("hi")], settings=make_settings(max_steps=5))
    run = await start_run(c, max_steps=50)
    assert run.budgets.max_steps == 5


async def test_wall_clock_timeout() -> None:
    class SlowLLM(ScriptedLLM):
        async def complete(self, **kw: Any) -> LLMResponse:
            await asyncio.sleep(1)
            raise AssertionError("unreachable")

    c = make_container(llm=SlowLLM([]))
    run = await c.runner.advance((await start_run(c, timeout_seconds=0.05)).id, "w1")
    assert run is not None and run.status == RunStatus.FAILED and run.error is not None
    assert run.error.startswith("timeout")


async def test_cancel_running_run_stops_at_next_step() -> None:
    holder: dict[str, Any] = {}

    class CancellingLLM(ScriptedLLM):
        async def complete(self, **kw: Any) -> LLMResponse:
            if self.calls == 1:  # user hits "cancel" while the second call is in flight
                await holder["c"].runs.cancel("tenant-a", holder["run_id"])
            return await super().complete(**kw)

    c = make_container(llm=CancellingLLM(looping_turns()))
    run = await start_run(c)
    holder.update(c=c, run_id=run.id)
    run = await c.runner.advance(run.id, "w1")
    assert run is not None and run.status == RunStatus.CANCELLED and run.step == 2


async def test_cancel_paused_and_queued_runs() -> None:
    c = make_container([tool_turn(REPORT, turn=0)])
    queued = await start_run(c)
    assert (await c.runs.cancel("tenant-a", queued.id)).status == RunStatus.CANCELLED
    assert (await c.runner.advance(queued.id, "w1")).status == RunStatus.CANCELLED  # type: ignore[union-attr]

    paused = await c.runner.advance((await start_run(c)).id, "w1")
    assert paused is not None and paused.status == RunStatus.AWAITING_APPROVAL
    assert (await c.runs.cancel("tenant-a", paused.id)).status == RunStatus.CANCELLED
    with pytest.raises(ConflictError):
        await c.runs.cancel("tenant-a", paused.id)
    assert deliveries(c) == 0
