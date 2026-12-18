"""The durable agent loop.

This is a *manual* Messages-API tool-use loop written as a resumable state machine.
``advance(run_id)`` loads the run's checkpoint, decides the next action purely
from persisted state, executes it, checkpoints, and repeats until the run finishes,
pauses for approval, or hits a budget:

    last message is user            -> call the LLM            -> checkpoint
    last message is assistant
      with tool_use blocks          -> approval gate? pause    -> checkpoint
                                       else execute all tools  -> checkpoint
    stop_reason end_turn            -> succeeded
    stop_reason refusal/max_tokens  -> failed (with reason)

Because the next action is a pure function of the checkpoint, *any* worker can
resume *any* run after a crash - it just calls ``advance`` again. Side effects are
protected by idempotency keys (``{run_id}:{tool_use_id}``), so replaying a step
whose tools already ran reuses the recorded results instead of re-executing them.

Why not the SDK tool runner? The runner executes tools as soon as the model asks;
an approval gate needs to stop *between* the model's request and the execution,
persist, and resume possibly hours later in another process. See docs/adr/0001.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import structlog

from app.config import Settings
from app.domain import Run, RunEvent, RunStatus, StaleRunError, ToolCall, ToolOutcome, TraceEntry
from app.infra import EventBus
from app.llm import LLM, SYSTEM_PROMPT, LLMPermanentError
from app.observability import (
    BUDGET_EXCEEDED,
    COST,
    LEASE_CONFLICTS,
    LLM_LATENCY,
    RESUMES,
    RUNS,
    STEPS,
    TOKENS,
    TOOL_CALLS,
    TOOL_LATENCY,
)
from app.pricing import estimate_cost
from app.store.base import RunStore
from app.tools.base import ToolContext, ToolRegistry

log = structlog.get_logger()


class RunLeasedError(Exception):
    """Another live worker holds this run's lease; leave the job for later."""


@dataclass
class _Execution:
    worker_id: str
    mark: float  # clock() at the last checkpoint, for active-time accounting


def tool_calls(message: dict[str, Any]) -> list[ToolCall]:
    content = message.get("content")
    if message.get("role") != "assistant" or not isinstance(content, list):
        return []
    return [
        ToolCall(tool_use_id=b["id"], name=b["name"], input=b.get("input") or {})
        for b in content
        if b.get("type") == "tool_use"
    ]


def final_text(content: list[dict[str, Any]]) -> str:
    return "\n".join(b["text"] for b in content if b.get("type") == "text").strip()


class AgentRunner:
    def __init__(
        self,
        settings: Settings,
        store: RunStore,
        llm: LLM,
        tools: ToolRegistry,
        events: EventBus,
        clock: Callable[[], float] = time.time,
        system_prompt: str = SYSTEM_PROMPT,
    ) -> None:
        self._settings = settings
        self._store = store
        self._llm = llm
        self._tools = tools
        self._events = events
        self._clock = clock
        self._system = system_prompt

    # ------------------------------------------------------------------ public API

    async def advance(self, run_id: str, worker_id: str) -> Run | None:
        """Drive a run forward until it finishes, pauses, or exhausts a budget.

        Raises ``RunLeasedError`` if another live worker owns the run and
        ``StaleRunError`` if this worker loses a checkpoint race.
        """
        run = await self._store.get_run(run_id)
        if run is None or run.status.terminal or run.status == RunStatus.AWAITING_APPROVAL:
            return run
        now = self._clock()
        if run.lease_owner and run.lease_owner != worker_id and (run.lease_expires_at or 0) > now:
            raise RunLeasedError(run_id)
        if run.status == RunStatus.RUNNING:
            # Was running and the lease lapsed: the previous worker died mid-run.
            RESUMES.labels("crash_recovery").inc()
            log.info("run_resumed_from_checkpoint", run_id=run_id, step=run.step, worker=worker_id)

        ex = _Execution(worker_id=worker_id, mark=now)
        run.status = RunStatus.RUNNING
        run.lease_owner = worker_id
        run = await self._checkpoint(run, ex)  # CAS: claims the lease atomically
        await self._emit(run, "run.running", {"step": run.step, "worker": worker_id})

        heartbeat = asyncio.create_task(self._heartbeat(run.id, worker_id))
        try:
            return await self._loop(run, ex)
        finally:
            heartbeat.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat

    async def fail(self, run_id: str, error: str) -> Run | None:
        """Mark a run failed out-of-band (e.g. job exhausted its retries)."""
        for _ in range(3):
            run = await self._store.get_run(run_id)
            if run is None or run.status.terminal:
                return run
            try:
                return await self._finish(run, _Execution("system", self._clock()), RunStatus.FAILED, error=error)
            except StaleRunError:
                continue
        return None

    # ------------------------------------------------------------------- the loop

    async def _loop(self, run: Run, ex: _Execution) -> Run:
        while True:
            if run.cancel_requested:
                return await self._finish(run, ex, RunStatus.CANCELLED, error="cancelled by user")
            exceeded = self._budget_exceeded(run, ex)
            if exceeded:
                BUDGET_EXCEEDED.labels(exceeded.split(":", 1)[0]).inc()
                return await self._finish(run, ex, RunStatus.FAILED, error=exceeded)

            last = run.messages[-1]
            calls = tool_calls(last)
            if last["role"] == "user" or run.last_stop_reason == "pause_turn":
                if run.step >= run.budgets.max_steps:
                    BUDGET_EXCEEDED.labels("max_steps").inc()
                    return await self._finish(
                        run, ex, RunStatus.FAILED, error=f"max_steps: budget of {run.budgets.max_steps} steps used"
                    )
                run, done = await self._llm_step(run, ex)
                if done:
                    return run
            elif calls:
                run, paused = await self._tool_step(run, ex, calls)
                if paused:
                    return run
            else:  # assistant turn without tools that wasn't terminal: nothing left to do
                return await self._finish(run, ex, RunStatus.SUCCEEDED, result=final_text(last["content"]))

    def _budget_exceeded(self, run: Run, ex: _Execution) -> str | None:
        if run.usage.total >= run.budgets.max_total_tokens:
            return f"max_total_tokens: used {run.usage.total} of {run.budgets.max_total_tokens}"
        if self._active_seconds(run, ex) >= run.budgets.timeout_seconds:
            return f"timeout: exceeded {run.budgets.timeout_seconds:g}s of execution time"
        return None

    def _active_seconds(self, run: Run, ex: _Execution) -> float:
        return run.active_seconds + (self._clock() - ex.mark)

    # ------------------------------------------------------------------ LLM step

    async def _llm_step(self, run: Run, ex: _Execution) -> tuple[Run, bool]:
        remaining = run.budgets.timeout_seconds - self._active_seconds(run, ex)
        started, t0 = self._clock(), time.perf_counter()
        try:
            response = await asyncio.wait_for(
                self._llm.complete(system=self._system, messages=run.messages, tools=self._tools.api_definitions()),
                timeout=max(remaining, 0.001),
            )
        except TimeoutError:
            BUDGET_EXCEEDED.labels("timeout").inc()
            error = "timeout: LLM call exceeded run time budget"
            return await self._finish(run, ex, RunStatus.FAILED, error=error), True
        except LLMPermanentError as exc:
            return await self._finish(run, ex, RunStatus.FAILED, error=f"llm_error: {exc}"), True
        elapsed = time.perf_counter() - t0

        cost = estimate_cost(response.model, response.usage)
        stop = response.stop_reason or "unknown"
        LLM_LATENCY.observe(elapsed)
        STEPS.labels(stop).inc()
        COST.inc(cost)
        for kind, value in response.usage.model_dump().items():
            TOKENS.labels(kind).inc(value)

        # Append the assistant turn exactly as returned - thinking blocks included.
        run.messages.append({"role": "assistant", "content": response.content})
        run.step += 1
        run.last_stop_reason = stop
        run.usage = run.usage.add(response.usage)
        run.cost_usd = round(run.cost_usd + cost, 6)
        run.trace.append(
            TraceEntry(
                step=run.step, kind="llm", name=response.model, started_at=started,
                duration_ms=round(elapsed * 1000, 2), stop_reason=stop, usage=response.usage, cost_usd=cost,
                output_preview=final_text(response.content)[:300] or None,
            )
        )
        await self._emit(run, "llm.response", {
            "step": run.step, "stop_reason": stop, "tokens": response.usage.total, "cost_usd": cost,
            "tool_calls": [c.name for c in tool_calls(run.messages[-1])],
        })

        if stop in ("end_turn", "stop_sequence"):
            return await self._finish(run, ex, RunStatus.SUCCEEDED, result=final_text(response.content)), True
        if stop == "refusal":
            # Server-side fallbacks already tried a fallback model; this is final.
            return await self._finish(
                run, ex, RunStatus.FAILED, error=f"refusal: {response.refusal_category or 'unspecified'}"
            ), True
        if stop == "max_tokens" and not tool_calls(run.messages[-1]):
            return await self._finish(run, ex, RunStatus.FAILED, error="max_tokens: output truncated"), True
        if stop not in ("tool_use", "pause_turn", "max_tokens"):
            return await self._finish(run, ex, RunStatus.FAILED, error=f"unexpected stop_reason: {stop}"), True
        return await self._checkpoint(run, ex), False

    # ----------------------------------------------------------------- tool step

    async def _tool_step(self, run: Run, ex: _Execution, calls: list[ToolCall]) -> tuple[Run, bool]:
        if run.last_stop_reason == "max_tokens":
            # A truncated turn may carry a cut-off tool input: never execute it, but
            # every tool_use still needs a tool_result in the next user message.
            results = [
                self._result_block(c, ToolOutcome(
                    content="Not executed: your response hit max_tokens and this call may be incomplete. "
                            "Re-issue it with a shorter response.", is_error=True))
                for c in calls
            ]
        else:
            undecided = [
                c for c in calls
                if self._tools.requires_approval(c.name) and c.tool_use_id not in run.approval_decisions
            ]
            if undecided:
                return await self._pause_for_approval(run, ex, undecided), True
            results = list(await asyncio.gather(*(self._execute(run, c) for c in calls)))

        # All results of a parallel turn go back in ONE user message, in order.
        run.messages.append({"role": "user", "content": results})
        run.pending_approvals = []
        return await self._checkpoint(run, ex), False

    async def _pause_for_approval(self, run: Run, ex: _Execution, calls: list[ToolCall]) -> Run:
        run.status = RunStatus.AWAITING_APPROVAL
        run.pending_approvals = calls
        run.lease_owner = None
        run.lease_expires_at = None
        run = await self._checkpoint(run, ex)
        RUNS.labels(RunStatus.AWAITING_APPROVAL.value).inc()
        await self._emit(run, "run.awaiting_approval", {
            "pending": [c.model_dump() for c in calls],
        })
        return run

    async def _execute(self, run: Run, call: ToolCall) -> dict[str, Any]:
        key = f"{run.id}:{call.tool_use_id}"
        decision = run.approval_decisions.get(call.tool_use_id)
        started, t0 = self._clock(), time.perf_counter()
        replay = False
        if decision is not None and not decision.approved:
            outcome = ToolOutcome(
                is_error=True,
                content=(
                    f"Rejected by human reviewer ({decision.decided_by}). "
                    f"Reason: {decision.reason or 'none given'}. The action was NOT performed. "
                    "Do not retry it; adapt your plan or finish without it."
                ),
            )
        elif (cached := await self._store.get_tool_result(key)) is not None:
            outcome, replay = cached, True  # executed before a crash: never run twice
        else:
            await self._emit(run, "tool.started", {"tool": call.name, "tool_use_id": call.tool_use_id})
            outcome = await self._tools.execute(
                call.name, call.input, ToolContext(tenant_id=run.tenant_id, run_id=run.id, idempotency_key=key)
            )
            # Record before the checkpoint: this is what makes replay safe.
            await self._store.save_tool_result(key, run.id, outcome)
        elapsed = time.perf_counter() - t0

        label = "replayed" if replay else ("error" if outcome.is_error else "ok")
        TOOL_CALLS.labels(call.name, label).inc()
        if not replay:
            TOOL_LATENCY.labels(call.name).observe(elapsed)
        run.trace.append(
            TraceEntry(
                step=run.step, kind="tool", name=call.name, started_at=started,
                duration_ms=round(elapsed * 1000, 2), tool_use_id=call.tool_use_id, args=call.input,
                is_error=outcome.is_error, idempotent_replay=replay, suspicious=outcome.suspicious,
                approval=None if decision is None else ("approved" if decision.approved else "rejected"),
                output_preview=outcome.content[:300],
            )
        )
        await self._emit(run, "tool.finished", {
            "tool": call.name, "tool_use_id": call.tool_use_id, "is_error": outcome.is_error,
            "idempotent_replay": replay, "suspicious": outcome.suspicious,
        })
        return self._result_block(call, outcome)

    @staticmethod
    def _result_block(call: ToolCall, outcome: ToolOutcome) -> dict[str, Any]:
        block: dict[str, Any] = {"type": "tool_result", "tool_use_id": call.tool_use_id, "content": outcome.content}
        if outcome.is_error:
            block["is_error"] = True
        return block

    # -------------------------------------------------------- persistence helpers

    async def _checkpoint(self, run: Run, ex: _Execution) -> Run:
        now = self._clock()
        run.active_seconds += now - ex.mark
        ex.mark = now
        if run.lease_owner is not None:
            run.lease_expires_at = now + self._settings.lease_ttl_seconds
        try:
            return await self._store.save_run(run)
        except StaleRunError:
            LEASE_CONFLICTS.inc()
            log.warning("checkpoint_conflict", run_id=run.id, worker=ex.worker_id, version=run.version)
            raise

    async def _finish(
        self, run: Run, ex: _Execution, status: RunStatus, *, result: str | None = None, error: str | None = None
    ) -> Run:
        run.status = status
        run.result = result
        run.error = error
        run.pending_approvals = []
        run.lease_owner = None
        run.lease_expires_at = None
        run = await self._checkpoint(run, ex)
        RUNS.labels(status.value).inc()
        log.info("run_finished", run_id=run.id, status=status.value, steps=run.step, error=error)
        await self._emit(run, f"run.{status.value}", {
            "result": result, "error": error, "steps": run.step, "tokens": run.usage.total,
            "cost_usd": run.cost_usd,
        })
        return run

    async def _heartbeat(self, run_id: str, worker_id: str) -> None:
        interval = self._settings.lease_ttl_seconds / 3
        while True:
            await asyncio.sleep(interval)
            await self._store.renew_lease(run_id, worker_id, self._clock() + self._settings.lease_ttl_seconds)

    async def _emit(self, run: Run, event_type: str, data: dict[str, Any]) -> None:
        try:
            await self._events.publish(RunEvent(run_id=run.id, type=event_type, data=data))
        except Exception:  # noqa: BLE001 - observability must never break execution
            log.exception("event_publish_failed", run_id=run.id, event=event_type)
