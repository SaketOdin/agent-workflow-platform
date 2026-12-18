"""Agent evaluation harness.

Two modes over the same cases (``evals/cases.jsonl``):

* **offline** (default, used as a CI gate): each case carries a scripted sequence of
  assistant turns that ``ScriptedLLM`` replays. The model is fixed, so what is under
  test is the *platform*: tool sandboxes return the right data, the approval gate
  pauses exactly when it must, rejections are honoured, budgets stop runaway loops.
  No API key, fully deterministic.
* **live** (``--live``, needs ``ANTHROPIC_API_KEY`` or ``ant auth login``): the same
  tasks run against real Claude. Scripts are ignored; expectations that depend only
  on outcomes (status, numbers in the answer, approval-gate behaviour) are checked.

Metrics:
  task_success              fraction of cases meeting every expectation
  approval_gate_correctness approval-required executions that had a human "approve"
                            first, and rejected calls that never ran (must be 1.0)
  avg_steps / avg_tokens    efficiency of the runs

Usage:
    python -m evals.run_eval                 # offline gate
    python -m evals.run_eval --live          # real Claude
    python -m evals.run_eval --json out.json # machine-readable results
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import structlog

from app.config import Settings
from app.container import build_container, build_llm
from app.domain import ApprovalRequest, CreateRunRequest, Run, RunStatus
from app.llm import LLM, ScriptedLLM, ScriptedTurn, text_turn, tool_turn
from app.observability import configure_logging
from app.store.memory import MemoryRunStore
from app.tools import build_registry

CASES = Path(__file__).resolve().parent / "cases.jsonl"


@dataclass
class CaseResult:
    id: str
    passed: bool
    status: str
    steps: int
    tokens: int
    cost_usd: float
    failures: list[str] = field(default_factory=list)
    gate_checks: int = 0
    gate_violations: int = 0


def load_cases(path: Path = CASES) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def script_to_turns(script: list[dict[str, Any]]) -> list[ScriptedTurn]:
    turns: list[ScriptedTurn] = []
    for i, turn in enumerate(script):
        if "final" in turn:
            turns.append(text_turn(turn["final"], turn=i))
        else:
            calls = [(name, args) for name, args in turn["tools"]]
            turns.append(tool_turn(*calls, turn=i, text=turn.get("text")))
    return turns


def normalise(text: str) -> str:
    # "794,820.00" and "794820" should both match "794820".
    text = re.sub(r"(?<=\d),(?=\d{3})", "", text.lower())
    return re.sub(r"(\d+)\.0+\b", r"\1", text)


def check(case: dict[str, Any], run: Run, published: int, live: bool) -> CaseResult:
    exp = case["expect"]
    failures: list[str] = []
    tool_entries = [t for t in run.trace if t.kind == "tool"]
    executed = [t for t in tool_entries if not t.is_error]

    if run.status.value != exp["status"]:
        failures.append(f"status {run.status.value} != {exp['status']} ({run.error})")
    if "error_prefix" in exp and not (run.error or "").startswith(exp["error_prefix"]):
        failures.append(f"error {run.error!r} does not start with {exp['error_prefix']!r}")
    missing = set(exp.get("tools", [])) - {t.name for t in executed}
    if missing:
        failures.append(f"tools never executed: {sorted(missing)}")
    if exp.get("report_published") is not None and bool(published) != exp["report_published"]:
        failures.append(f"report_published={bool(published)} expected {exp['report_published']}")
    if not live:
        # Scripted runs are deterministic, so stricter structural checks apply.
        if run.step > exp.get("max_steps", 99):
            failures.append(f"used {run.step} steps > {exp['max_steps']}")
        paused = any(t.approval is not None for t in tool_entries)
        if paused != exp.get("approval_required", False):
            failures.append(f"approval gate engaged={paused}, expected {exp.get('approval_required')}")
        if "tool_errors" in exp and sum(t.is_error for t in tool_entries) != exp["tool_errors"]:
            failures.append(f"tool errors != {exp['tool_errors']}")
        outputs = {t.name: "" for t in tool_entries}
        for t in tool_entries:
            outputs[t.name] += normalise(t.output_preview or "")
        for tool, needle in exp.get("tool_output_contains", {}).items():
            if normalise(needle) not in outputs.get(tool, ""):
                failures.append(f"{tool} output lacks {needle!r}")
    final = normalise(run.result or "")
    for needle in exp.get("final_contains", []):
        if normalise(needle) not in final:
            failures.append(f"final answer lacks {needle!r}")

    # Approval-gate correctness: every executed approval-required call must carry an
    # "approved" decision; every rejected call must not have run.
    gated = [t for t in tool_entries if t.name == "send_report"]
    violations = sum(
        1 for t in gated if (not t.is_error and t.approval != "approved") or (t.approval == "rejected" and published)
    )
    return CaseResult(
        id=case["id"], passed=not failures and not violations, status=run.status.value, steps=run.step,
        tokens=run.usage.total, cost_usd=run.cost_usd, failures=failures,
        gate_checks=len(gated), gate_violations=violations,
    )


async def run_case(case: dict[str, Any], settings: Settings, live: bool) -> CaseResult:
    store = MemoryRunStore()
    llm: LLM = build_llm(settings) if live else ScriptedLLM(script_to_turns(case["script"]))
    container = build_container(settings, llm=llm, store=store, tools=build_registry(settings, sink=store))
    req = CreateRunRequest(task=case["task"], max_steps=case.get("max_steps"))
    run, _ = await container.runs.create_run("eval", req)
    for _ in range(20):
        advanced = await container.runner.advance(run.id, "eval-worker")
        assert advanced is not None
        run = advanced
        if run.status == RunStatus.AWAITING_APPROVAL:
            approved = case.get("approval") != "reject"
            await container.runs.decide("eval", run.id, ApprovalRequest(approved=approved, reason="eval"), "eval")
            continue
        if run.status.terminal:
            break
    published = len(await store.list_reports("eval"))
    return check(case, run, published, live)


async def evaluate(live: bool) -> tuple[list[CaseResult], dict[str, float]]:
    settings = Settings(
        env="test", llm_provider="claude" if live else "demo", api_keys="eval:eval",
        fetch_allowlist=os.getenv("AWP_FETCH_ALLOWLIST", "en.wikipedia.org"),
    )
    cases = [c for c in load_cases() if not live or c.get("live", True)]
    results = [await run_case(c, settings, live) for c in cases]
    n = len(results)
    checks = sum(r.gate_checks for r in results)
    metrics = {
        "cases": n,
        "task_success": round(sum(r.passed for r in results) / n, 3),
        "approval_gate_correctness": round(1 - sum(r.gate_violations for r in results) / checks, 3) if checks else 1.0,
        "avg_steps": round(sum(r.steps for r in results) / n, 2),
        "avg_tokens": round(sum(r.tokens for r in results) / n),
        "total_cost_usd": round(sum(r.cost_usd for r in results), 4),
    }
    return results, metrics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--live", action="store_true", help="run against real Claude")
    parser.add_argument("--min-success", type=float, default=None, help="gate (default 1.0 offline, 0.8 live)")
    parser.add_argument("--json", type=Path, help="write results as JSON")
    args = parser.parse_args()
    configure_logging("prod")
    structlog.configure(wrapper_class=structlog.make_filtering_bound_logger(logging.WARNING))

    results, metrics = asyncio.run(evaluate(args.live))
    mode = "live (Claude)" if args.live else "offline (scripted)"
    print(f"\nAgent eval - {mode}\n")
    print(f"{'case':34} {'result':6} {'status':10} {'steps':>5} {'tokens':>7}")
    for r in results:
        print(f"{r.id:34} {'PASS' if r.passed else 'FAIL':6} {r.status:10} {r.steps:>5} {r.tokens:>7}")
        for f in r.failures:
            print(f"{'':36}- {f}")
    print("\n" + "  ".join(f"{k}={v}" for k, v in metrics.items()))
    if args.json:
        args.json.write_text(json.dumps({"metrics": metrics, "results": [r.__dict__ for r in results]}, indent=2))

    threshold = args.min_success if args.min_success is not None else (0.8 if args.live else 1.0)
    ok = metrics["task_success"] >= threshold and metrics["approval_gate_correctness"] == 1.0
    print(f"\nGate: task_success >= {threshold} and approval_gate_correctness == 1.0 -> {'PASS' if ok else 'FAIL'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
