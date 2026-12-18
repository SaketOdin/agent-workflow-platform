# Interview guide: questions you should be able to answer about this project

Read `ARCHITECTURE.md` first, then practise answering these out loud. Each answer
points at the file where the idea lives, so you can show the code.

## Agents and the Claude API

**Q: Walk me through one agent step.** (`app/agent.py: _llm_step, _tool_step`)
Load the run, send the conversation + tool definitions to Claude, append the assistant
turn *exactly* as returned, checkpoint. If `stop_reason == "tool_use"`, check the
approval policy, run all requested tools in parallel, put every `tool_result` in one
user message, checkpoint, repeat. `end_turn` finishes the run.

**Q: Why did you write the loop yourself instead of using the SDK's tool runner?** (ADR 0001)
The runner executes a tool as soon as the model asks. I need to stop *between* the
request and the execution, persist, and resume hours later on another machine. That
needs the loop to be a state machine over persisted state - the runner keeps it in a
Python object.

**Q: When would you use Anthropic Managed Agents instead?** (ARCHITECTURE §3.1)
When the team doesn't need to own execution: Anthropic hosts the loop and a sandboxed
workspace, agents are versioned objects, permission policies cover approvals, and
sessions stream events. It's less code. I'd stay self-hosted when the durability and
approval mechanics are the product (as here), when tools must run inside our network,
or when data-retention requirements rule out a hosted session store.

**Q: Why must you append `response.content` unchanged?** (`app/llm.py`, `test_multi_step_loop...`)
It contains thinking blocks with signatures. On this model thinking is tied to the
conversation; editing or dropping blocks breaks that and can 400. I store
`block.to_dict()` (exactly the fields the API sent) and send it back verbatim.

**Q: Why are all parallel tool results in one message?**
That's the protocol: each `tool_use` needs a matching `tool_result` in the next user
turn. Splitting them across messages also teaches the model to stop calling tools in
parallel. `test_multi_step_loop_with_parallel_tool_calls` asserts it.

**Q: What does `strict: true` buy you, and why validate anyway?** (`app/tools/base.py`)
Strict tool use guarantees the input matches the schema (all fields required,
`additionalProperties: false`). I still validate with pydantic in the registry: defence
in depth, and the scripted/demo LLMs don't go through the API.

**Q: How do you handle each stop reason?** (`_llm_step`)
`tool_use` → run tools. `end_turn` → succeed. `refusal` → fail with the category (the
server-side fallback model already had its chance; never run that turn's tools).
`max_tokens` with tool calls → don't execute possibly-truncated input; return
`is_error` results asking for a shorter retry. `max_tokens` without tools → fail.
`pause_turn` → send the paused turn back to continue.

**Q: Why can't you force the model to call a tool?**
On `claude-opus-5-5` forced `tool_choice` (`any`/`tool`) returns a 400. Use `auto`,
steer in the prompt, and rely on `strict` schemas for argument validity.

**Q: How do you control cost?** (`app/llm.py`, `app/pricing.py`, budgets in `agent.py`)
Effort setting (`medium` default), prompt caching (static system prompt + deterministic
tool order + top-level auto-cache for the growing conversation), token and step
budgets, per-step cost estimate in the trace and a Prometheus counter.

## Human in the loop

**Q: What happens when the agent wants to send the report?** (`_tool_step`, `services.decide`)
The tool's policy says `requires_approval`. The worker saves the run as
`awaiting_approval` with the pending call, releases the lease and acks the job. Nothing
waits in memory. `POST /approvals` records the decision with CAS and re-enqueues; any
worker resumes from the checkpoint.

**Q: What if the reviewer rejects?**
The model receives a `tool_result` with `is_error: true` and the reason, and adapts
(e.g. answers in plain text). `test_reject_returns_error_result_and_model_adapts`.

**Q: The model calls a safe tool and a risky tool in the same turn. What runs?**
Nothing until the risky one is decided - the reviewer sees the full intent and we never
leave a half-executed batch. Then both run and both results go back together.
`test_mixed_batch_waits_for_approval_before_running_anything`.

**Q: Could a malicious web page talk the agent into skipping approval?**
No. Policy is code on the tool class; the model can only *request* tools. Tool output is
wrapped/escaped and labelled untrusted, and flagged if it looks like injection - but the
real guarantee is that approval doesn't depend on the model behaving.

## Durable execution (system design core)

**Q: A worker is SIGKILLed after sending the report but before saving. What happens?**
(`test_crash_after_side_effect_resumes_without_re_executing`)
The job was never acked, so Redis reassigns it after the claim timeout. The new worker
sees the lease expired, claims it, and the state machine says "execute these tool calls"
again - but the result is already recorded under `run_id:tool_use_id`, so it's replayed,
not re-executed. And the report outbox has a unique key, so even a crash between the
side effect and the record can't duplicate it.

**Q: At-least-once vs exactly-once?**
Delivery is at-least-once (consumer groups + ack after work). Execution is made
effectively-once by idempotency keys and idempotent sinks. True exactly-once across a
crash boundary is impossible; you design for duplicates instead.

**Q: How do you stop two workers running the same run?** (`_checkpoint`, `store/postgres.py: save_run`, ADR 0002)
Leases (TTL + heartbeat) for the common case, and compare-and-swap on a version column
for correctness: a worker whose lease lapsed fails its next write with
`StaleRunError` and stops. Locks held across LLM calls would tie up DB connections
for minutes; optimistic concurrency doesn't.

**Q: Why is the queue claim timeout longer than the lease TTL?**
So a reclaimed job finds the previous lease expired and can proceed. If it were
shorter, the new worker would see a live lease and just defer.

**Q: Why does the queue message only contain the run id?**
State lives in Postgres. A message is a "please advance" signal, so duplicates,
redelivery and reordering are harmless, and messages stay tiny.

**Q: What if a message is lost entirely?** (`services.recover_stale_runs`, `worker._recovery_loop`)
A sweeper re-enqueues `queued`/`running` runs with an expired lease and no recent
checkpoint. Duplicate enqueues are no-ops.

**Q: Why checkpoint after every step? Isn't that expensive?**
Two writes per step versus an LLM call that takes seconds and costs money - the write
is noise. The real cost is rewriting a growing document; at scale I'd move to an
append-only steps table.

**Q: How does cancellation work while the model is thinking?**
Running runs get an out-of-band `cancel_requested` flag (doesn't bump the version, so no
CAS conflict). The loop checks it at every step boundary.
`test_cancel_running_run_stops_at_next_step`.

**Q: Would you use Temporal?** (ADR 0002)
It's the right tool once we need durable timers (approval TTLs), signals, child
workflows or sagas. For this scope, a checkpoint row + lease + CAS is simpler to operate
and to explain, and the ports make swapping possible.

## Tools and security

**Q: How is the SQL tool sandboxed?** (`app/tools/sql.py`)
Four layers: lexical single-`SELECT` gate, sqlite authorizer (read-only actions, no
`load_extension`), `PRAGMA query_only`, and an in-memory copy of the data. Plus a
progress-handler timeout (`WITH RECURSIVE` bombs) and a row cap. The authorizer test
proves the lexical gate isn't the only defence.

**Q: How do you prevent SSRF in `fetch_url`?** (`app/tools/http_fetch.py`)
Allowlisted hosts, HTTPS on 443 only, no credentials, resolve DNS and require every IP
to be public (blocks `169.254.169.254`), follow redirects manually and re-validate each
hop, cap size and time. Residual risk is DNS rebinding → egress proxy in production.

**Q: Why not `eval` for the calculator, even with no builtins?**
`().__class__.__mro__...` reaches arbitrary objects without builtins. An AST allowlist
makes anything else unrepresentable; exponent and magnitude caps stop `9**9**9`.

## Observability and quality

**Q: How would you debug a run a customer complains about?**
`GET /trace`: every LLM step with tokens/cost/stop reason and every tool call with args,
duration, errors, approval decisions and replays. SSE replays the event history.
Metrics show whether it's systemic (refusals, budget stops, lease conflicts).

**Q: How do you test an LLM system in CI without an API key?** (`evals/run_eval.py`, `app/llm.py: ScriptedLLM`)
A scripted LLM replays fixed assistant turns. It picks the turn from the conversation
state (count of assistant messages), not a call counter, so crash-resume tests replay
deterministically. The offline eval checks platform guarantees: correct tool data,
approval gate engaged exactly when expected, rejections honoured, budgets enforced.
`--live` runs the same tasks on real Claude and checks outcomes.

**Q: What does "approval_gate_correctness" measure?**
Every executed approval-required call had an explicit "approved" decision, and every
rejected call produced no side effect. It must be exactly 1.0 to pass the gate.

## Scaling

**Q: What's the bottleneck at 10× load?** (ARCHITECTURE §4)
LLM latency and token spend. Workers are I/O-bound async processes - scale on queue
depth (KEDA), not CPU. Postgres handles a few writes per second easily; checkpoint size
is the first storage issue. Prompt caching is the biggest cost lever.

**Q: What would you build next?** (ARCHITECTURE §8)
Append-only step storage, approval TTLs/RBAC/notifications, per-tenant token quotas,
context compaction for long runs, an egress proxy, and LLM-as-judge live evals.
