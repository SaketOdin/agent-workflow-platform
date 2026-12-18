"""``send_report``: the side-effecting tool, gated behind human approval.

It "publishes" a report to the tenant's outbox. Two properties matter more than
the side effect itself:

* ``requires_approval=True`` - the agent loop pauses before executing it.
* The write is keyed by the tool call's idempotency key and the sink ignores a key
  it has already seen. So even if a worker crashes *after* delivering but *before*
  checkpointing, the replayed call is a no-op (effectively-once delivery).
"""

from __future__ import annotations

from typing import ClassVar, Protocol

from pydantic import Field

from app.domain import Report
from app.tools.base import ToolArgs, ToolContext, ToolPolicy


class ReportSink(Protocol):
    async def put_report(self, report: Report) -> tuple[Report, bool]:
        """Insert unless ``report.idempotency_key`` exists; return (stored, created)."""
        ...


class SendReportArgs(ToolArgs):
    title: str = Field(description="Short report title.", max_length=200)
    body: str = Field(description="Report body in Markdown, including the key numbers.", max_length=20_000)


class SendReportTool:
    name: ClassVar[str] = "send_report"
    description: ClassVar[str] = (
        "Publish a final Markdown report to the requester's team. This is an external side effect: "
        "a human must approve it before it is sent, and it may be rejected. Call it once, at the end."
    )
    args_model: ClassVar[type[ToolArgs]] = SendReportArgs
    policy: ClassVar[ToolPolicy] = ToolPolicy(requires_approval=True, side_effecting=True)

    def __init__(self, sink: ReportSink) -> None:
        self._sink = sink
        self.deliveries = 0  # observable in tests: real (non-deduplicated) deliveries

    async def run(self, args: SendReportArgs, ctx: ToolContext) -> str:
        report, created = await self._sink.put_report(
            Report(
                tenant_id=ctx.tenant_id,
                run_id=ctx.run_id,
                idempotency_key=ctx.idempotency_key,
                title=args.title,
                body=args.body,
            )
        )
        if created:
            self.deliveries += 1
        return f"Report '{report.title}' published with id {report.id}."
