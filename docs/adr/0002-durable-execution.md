# ADR 0002: Durable execution with checkpoints, leases, CAS and idempotency keys

**Status:** Accepted

## Context
Workers are disposable (deploys, autoscaling, OOM). Jobs are delivered at least once.
An agent run spans many LLM calls and may include side effects (publishing a report).
We need crash recovery without repeating side effects, and never two workers making
progress on the same run.

## Options
1. **Workflow engine** (Temporal, AWS Step Functions): event-sourced history, replay,
   timers, signals for approvals. Excellent, but another platform to run and a
   programming model to learn; LLM calls must be wrapped as activities.
2. **Row lock for the whole run** (`SELECT ... FOR UPDATE` held across LLM calls):
   simple, but holds a DB connection and transaction open for minutes.
3. **Checkpoint document + lease + optimistic concurrency + idempotency keys.**

## Decision
Option 3:
* Persist the full run document after every step (JSONB in Postgres).
* A worker claims a run by CAS-writing `lease_owner`/`lease_expires_at` (TTL 60 s),
  renewed by a heartbeat; others leave the job un-acked while the lease is live.
* Every write is `UPDATE ... WHERE version = $expected`; losers get `StaleRunError`.
* Tool results are stored under `{run_id}:{tool_use_id}` before the checkpoint and
  reused on replay; the side-effecting sink deduplicates on the same key.
* Queue claim timeout (120 s) > lease TTL so a reclaimed job finds the lease expired.

## Consequences
* (+) No extra infrastructure; easy to reason about and to test (crash injection tests
  in `tests/test_agent.py`).
* (+) A paused run is just a row; approvals are a CAS update + enqueue.
* (−) Whole-document rewrites grow with conversation size → append-only step table later.
* (−) Effectively-once relies on idempotent sinks for the crash-after-effect window.
* Revisit when: we need durable timers (approval TTLs, scheduled runs), long-running
  child workflows, or cross-service sagas → Temporal.
