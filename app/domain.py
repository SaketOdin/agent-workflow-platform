"""Domain model: runs, their checkpointed state, approvals, traces and events.

A ``Run`` is the unit of durable execution. Everything the agent loop needs to
continue after a crash lives on it: the full Messages-API conversation, the step
counter, budgets, token usage, pending approvals and the trace. It is persisted
after every step ("checkpoint"), so any worker can pick it up and resume.
"""

from __future__ import annotations

import time
import uuid
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:20]}"


class RunStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    AWAITING_APPROVAL = "awaiting_approval"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        return self in (RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED)


class Budgets(BaseModel):
    max_steps: int = Field(ge=1)
    max_total_tokens: int = Field(ge=1_000)
    timeout_seconds: float = Field(gt=0)


class TokenUsage(BaseModel):
    input_tokens: int = 0
    output_tokens: int = 0
    cache_creation_input_tokens: int = 0
    cache_read_input_tokens: int = 0

    @property
    def total(self) -> int:
        return (
            self.input_tokens
            + self.output_tokens
            + self.cache_creation_input_tokens
            + self.cache_read_input_tokens
        )

    def add(self, other: TokenUsage) -> TokenUsage:
        return TokenUsage(
            input_tokens=self.input_tokens + other.input_tokens,
            output_tokens=self.output_tokens + other.output_tokens,
            cache_creation_input_tokens=self.cache_creation_input_tokens
            + other.cache_creation_input_tokens,
            cache_read_input_tokens=self.cache_read_input_tokens + other.cache_read_input_tokens,
        )


class ToolCall(BaseModel):
    """A ``tool_use`` block the model emitted."""

    tool_use_id: str
    name: str
    input: dict[str, Any]


class ApprovalDecision(BaseModel):
    approved: bool
    reason: str | None = None
    decided_by: str
    decided_at: float = Field(default_factory=time.time)


class ToolOutcome(BaseModel):
    """Result of executing one tool call; stored under its idempotency key."""

    content: str
    is_error: bool = False
    truncated: bool = False
    suspicious: bool = False  # tool output looked like a prompt-injection attempt


class TraceEntry(BaseModel):
    step: int
    kind: Literal["llm", "tool"]
    name: str
    started_at: float
    duration_ms: float
    # llm entries
    stop_reason: str | None = None
    usage: TokenUsage | None = None
    cost_usd: float = 0.0
    # tool entries
    tool_use_id: str | None = None
    args: dict[str, Any] | None = None
    is_error: bool = False
    idempotent_replay: bool = False
    approval: Literal["approved", "rejected"] | None = None
    suspicious: bool = False
    output_preview: str | None = None


class Run(BaseModel):
    id: str = Field(default_factory=lambda: new_id("run"))
    tenant_id: str
    task: str
    status: RunStatus = RunStatus.QUEUED
    model: str
    budgets: Budgets
    client_request_id: str | None = None
    metadata: dict[str, str] = Field(default_factory=dict)

    # --- checkpointed execution state
    messages: list[dict[str, Any]] = Field(default_factory=list)
    step: int = 0  # number of completed LLM calls
    last_stop_reason: str | None = None
    usage: TokenUsage = Field(default_factory=TokenUsage)
    cost_usd: float = 0.0
    active_seconds: float = 0.0  # wall-clock spent executing (excludes approval waits)
    pending_approvals: list[ToolCall] = Field(default_factory=list)
    approval_decisions: dict[str, ApprovalDecision] = Field(default_factory=dict)
    trace: list[TraceEntry] = Field(default_factory=list)
    result: str | None = None
    error: str | None = None

    # --- concurrency control (see docs/adr/0002)
    version: int = 0
    cancel_requested: bool = False
    lease_owner: str | None = None
    lease_expires_at: float | None = None

    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)


class RunSummary(BaseModel):
    """Public view of a run: everything except the raw conversation and trace."""

    id: str
    tenant_id: str
    task: str
    status: RunStatus
    model: str
    step: int
    budgets: Budgets
    usage: TokenUsage
    cost_usd: float
    pending_approvals: list[ToolCall]
    result: str | None
    error: str | None
    metadata: dict[str, str]
    created_at: float
    updated_at: float

    @classmethod
    def of(cls, run: Run) -> RunSummary:
        return cls.model_validate(run.model_dump(include=set(cls.model_fields)))


class RunEvent(BaseModel):
    id: str = ""  # assigned by the event bus; used as the SSE `id:` for resumption
    run_id: str
    type: str
    data: dict[str, Any] = Field(default_factory=dict)
    ts: float = Field(default_factory=time.time)


TERMINAL_EVENTS = {"run.succeeded", "run.failed", "run.cancelled"}


class RunJob(BaseModel):
    """Queue message: 'advance this run'. Carries no state - the run store does."""

    run_id: str
    attempt: int = 1


class Report(BaseModel):
    id: str = Field(default_factory=lambda: new_id("rpt"))
    tenant_id: str
    run_id: str
    idempotency_key: str
    title: str
    body: str
    created_at: float = Field(default_factory=time.time)


# ----------------------------------------------------------------------------- API


class CreateRunRequest(BaseModel):
    task: str = Field(min_length=3, max_length=8_000)
    max_steps: int | None = Field(default=None, ge=1, le=100)
    max_total_tokens: int | None = Field(default=None, ge=1_000)
    timeout_seconds: float | None = Field(default=None, gt=0, le=3_600)
    metadata: dict[str, str] = Field(default_factory=dict)


class ApprovalRequest(BaseModel):
    approved: bool
    reason: str | None = Field(default=None, max_length=2_000)
    tool_use_id: str | None = Field(
        default=None, description="Decide one pending call; omit to decide all pending calls."
    )


class StaleRunError(Exception):
    """Optimistic-concurrency conflict: someone else checkpointed this run first."""
