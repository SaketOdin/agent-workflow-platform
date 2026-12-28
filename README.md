# Agent Workflow Platform

A multi-tenant, production-style service for running **AI agents durably**. Users submit
a task ("Compute FY2025 revenue by region and send the team a report"); a
**Claude-powered agent** plans and executes it with tools, **pauses for human approval**
before risky actions, and **survives worker crashes** by resuming from a checkpoint
without repeating side effects.

Built to demonstrate AI engineering *and* backend system design: a hand-written
tool-use loop, human-in-the-loop control, durable execution, idempotency, sandboxed
tools, budgets, tracing, and evaluation-driven CI.

![CI](https://github.com/SaketOdin/agent-workflow-platform/actions/workflows/ci.yml/badge.svg)

## Contents

- [The problem](#the-problem)
- [The solution](#the-solution)
- [Highlights](#highlights)
- [Architecture](#architecture)
- [High-level design](#high-level-design)
- [Low-level design](#low-level-design)
- [Design decisions](#design-decisions)
- [Quick start](#quick-start)
- [API](#api)
- [Project layout](#project-layout)
- [Configuration](#configuration)
- [Built with](#built-with)
- [Run in a dev container](#run-in-a-dev-container)
- [Known limits](#known-limits)
- [Glossary](#glossary)
- [License](#license)

## The problem

An agent demo runs in one process for a minute. In production an agent may run for a long time, spend money and change things, and then:

- The server restarts in the middle. Is the work lost? Is the report sent **twice**?
- The agent is about to do something risky. Who stops it?
- It loops. Who pays?
- Something went wrong yesterday. What exactly did it do?

A simple `while` loop around a model answers none of these.

## The solution

Treat an agent run as a durable job.

- **State is saved after every step.** A worker holds a run only for a short lease. If it dies, another continues from the last save.
- **Finished steps are never repeated.** Each tool result is stored under its own key before the run moves on.
- **Risky tools stop the run** until a person approves or rejects.
- **Budgets** limit steps, tokens and time.
- **Every step is recorded** with arguments, time, tokens and cost.

## Highlights

| Area | What's implemented |
|---|---|
| **Agent loop** | Manual Messages-API tool-use loop on `claude-opus-5-5` (adaptive thinking, configurable effort, `strict` tool schemas, parallel tool calls, every `stop_reason` handled, server-side refusal fallback) |
| **Human-in-the-loop** | Per-tool approval policy in code; run pauses as `awaiting_approval`, persists, and resumes on `POST /approvals`; rejections go back to the model as `is_error` results so it adapts |
| **Durable execution** | Run state checkpointed after every step; leases + compare-and-swap versions guarantee one active executor; crashed runs resume on any worker; recovery sweeper for lost jobs |
| **Idempotency** | Tool calls keyed `{run_id}:{tool_use_id}`; results recorded before checkpoint; side-effecting outbox deduplicates on the key; `Idempotency-Key` header on run creation |
| **Tool sandboxing** | Calculator via AST allowlist (no `eval`); read-only SQL with 4 independent layers; HTTP fetch with host allowlist, SSRF/private-IP blocking on every redirect, size/time caps |
| **Guardrails** | Max steps, max total tokens, wall-clock budget, cancellation; tool outputs wrapped as untrusted data and flagged when they look like prompt injection |
| **Observability** | Per-step trace (tool, args, duration, tokens, cost) at `/trace`; live SSE event stream with `Last-Event-ID` resume; Prometheus metrics; structured logs; optional OpenTelemetry |
| **Multi-tenancy** | API key resolves the tenant server-side; every read and action is tenant-scoped (foreign ids return 404) |
| **Quality** | 92 tests + 6 Postgres/Redis integration tests (loop, approvals, crash recovery, budgets, sandboxes, API wire format, SSE); offline eval with a scripted LLM gates CI with no API key; `--live` mode runs the same tasks on real Claude |
| **Delivery** | Multi-stage non-root Docker image, docker-compose stack (API, workers, Postgres, Redis, Jaeger, Prometheus), Kubernetes manifests, GitHub Actions with Postgres/Redis service containers |

## Architecture

```mermaid
flowchart LR
    C[Client / reviewer] -->|REST + SSE| API[FastAPI replicas]
    API -->|create / approve / cancel| PG[(Postgres: runs, checkpoints,<br/>tool results, report outbox)]
    API -->|enqueue run id| Q[[Redis Streams: job queue]]
    Q --> W1[Worker] & W2[Worker]
    W1 & W2 -->|load checkpoint, CAS save| PG
    W1 & W2 -->|Messages API| CL[Claude]
    W1 & W2 -->|sandboxed tools| T[SQL / HTTP / calculator / report]
    W1 & W2 -->|run events| E[[Redis Streams: event log]]
    E -->|SSE| API
```

The agent loop is a resumable state machine: the next action is a pure function of the
persisted run, so *any* worker can continue *any* run. Design, sequence diagrams
(lifecycle, approval, crash recovery), capacity estimates and failure modes:
**[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** · Decisions: [docs/adr](docs/adr) ·
Interview prep: [docs/INTERVIEW_GUIDE.md](docs/INTERVIEW_GUIDE.md)

## High-level design

### Main parts

| Part | What it is responsible for | Code |
|---|---|---|
| **User** | Sends a task, watches it and approves risky steps. |  |
| **HTTP API** | Receives tasks, approvals and requests for live events. | [`create_run`](app/api.py) |
| **Run service** | The rules behind each web address. | [`RunService`](app/services.py) |
| **Job queue** | Holds small messages that tell a worker which run to continue. | [`RedisStreamQueue`](app/infra.py) |
| **Worker** | Takes a job and moves the run forward. | [`handle_job`](app/worker.py) |
| **Agent runner** | Decides the next step from saved state, does it and saves again. | [`AgentRunner`](app/agent.py) |
| **Claude adapter** | Sends the conversation to Claude and returns its answer. | [`ClaudeLLM`](app/llm.py) |
| **Run store** | Keeps every run safely, with a version number. | [`PostgresRunStore`](app/store/postgres.py) |
| **Tools** | The only actions the agent can take. | [`ToolRegistry`](app/tools/base.py) |

### Layers

| Layer | Purpose | Where |
|---|---|---|
| Entry points | Web app and background worker | [`app/main.py`](app/main.py), [`app/api.py`](app/api.py), [`app/worker.py`](app/worker.py) |
| Use cases | Create, approve, cancel and recover runs | [`app/services.py`](app/services.py) |
| Agent loop | Step-by-step execution with saves | [`app/agent.py`](app/agent.py), [`app/llm.py`](app/llm.py), [`app/pricing.py`](app/pricing.py) |
| Tools | Safe actions with their own rules | [`app/tools`](app/tools) |
| Storage and messaging | Saved runs, queue and live events | [`app/store`](app/store), [`app/infra.py`](app/infra.py) |
| Shared basics | Data shapes, settings and wiring | [`domain.py`](app/domain.py) [`config.py`](app/config.py) [`container.py`](app/container.py) [`observability.py`](app/observability.py) |
| Evaluation | Replays scripted cases to check behaviour | [`evals`](evals) |

## Low-level design

### Step by step: from task to finished report

1. POST /v1/runs creates a run for this customer. [`create_run`](app/api.py)
2. The run is saved and a job is put on the queue. [`RunService.create_run`](app/services.py)
3. A worker takes the job. [`handle_job`](app/worker.py)
4. advance() takes a lease, so only one worker holds the run. [`AgentRunner.advance`](app/agent.py)
5. The loop asks Claude for the next step. [`AgentRunner._llm_step`](app/agent.py)
6. Claude asks for tools. Safe ones run now; risky ones are put aside. [`AgentRunner._tool_step`](app/agent.py)
7. For a risky one the run is saved as "awaiting approval" and the worker lets go. [`AgentRunner._pause_for_approval`](app/agent.py)
8. A person approves, and the run goes back on the queue. [`RunService.decide`](app/services.py)
9. The tool runs, its result is saved, and the loop continues until the final answer. [`AgentRunner._finish`](app/agent.py)

### Step by step: a worker that crashes

1. The worker regularly renews its lease while it works. [`AgentRunner._heartbeat`](app/agent.py)
2. After a crash the lease runs out. [`RunStore.renew_lease`](app/store/base.py)
3. A regular sweep finds runs that stopped moving. [`RunService.recover_stale_runs`](app/services.py)
4. Another worker loads the last saved state. [`AgentRunner.advance`](app/agent.py)
5. Before running a tool it looks for a saved result with the same key, so finished work is not repeated. [`AgentRunner._execute`](app/agent.py)

### Run states

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running: worker takes the lease
    running --> awaiting_approval: risky tool requested
    awaiting_approval --> queued: approved or rejected
    running --> queued: worker died, run recovered
    running --> succeeded
    running --> failed: error or budget used up
    queued --> cancelled
    running --> cancelled
    awaiting_approval --> cancelled
```

While a run waits for approval, no worker is blocked.

### Data model

| Table | Holds |
|---|---|
| `runs` | The whole run as JSON, plus `status`, `version`, `lease_owner` and `lease_expires_at` as columns. A unique index on `(tenant_id, client_request_id)` makes creating a run safe to repeat |
| `tool_results` | One row per tool call, key `run_id:tool_use_id` |
| `reports` | Reports that were sent, with a unique `idempotency_key` |

A queue message carries only the run's id. The saved run is the single truth, so an old message cannot bring back old data.

### How a crash is survived

1. A worker takes a 60-second lease and renews it while it works.
2. Each save checks the `version` number. If another worker saved first, the older one is refused (`StaleRunError`).
3. Before a tool runs, the platform looks for a saved result under its key. If there is one, it is reused and marked `idempotent_replay`.
4. The result is saved **before** the run's checkpoint. A crash between the two is therefore safe.
5. Every 30 seconds a sweep puts runs with an expired lease back on the queue.

### Tool safety

| Tool | Protection |
|---|---|
| Calculator | Own parser, never `eval`; limits on length, size and exponent |
| SQL | Read-only sample database, row limit, dangerous functions blocked |
| Web fetch | Allowed sites only, at most 3 redirects, size limit |
| Send report | Needs approval, and has an idempotency key |

If the model's turn was cut off by the token limit, its tool calls are **not** executed, because the input may be incomplete. If a person rejects an action, the model is told why and told not to try again.

### Default budgets

12 steps · 400,000 tokens · 300 seconds of active time · 15 seconds per tool.

## Design decisions

| Decision | Why |
|---|---|
| Save after every step | A crash loses at most the step in progress |
| A version number on each save | If two workers clash, the older one is refused instead of overwriting newer work |
| Jobs carry only an id | The saved run is the single truth, so an old message cannot bring back old data |
| Approval rules live in code | The model cannot talk its way past them |
| No eval in the calculator | Running text as code could give an attacker control |

## Quick start

### 1. Offline, in-memory (no Docker, no API key)

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest -q                     # full test suite in a few seconds
python -m evals.run_eval      # offline agent eval (the CI gate)
uvicorn app.main:app --reload # http://localhost:8000/docs
```

Offline mode uses `DemoLLM`, a deterministic planner that runs the canonical
"regional sales report" task end-to-end (SQL, parallel tool calls, approval, report)
so you can explore the platform without credentials.

### 2. With real Claude

```bash
ant auth login                # or: export ANTHROPIC_API_KEY=...
export AWP_LLM_PROVIDER=claude
uvicorn app.main:app --reload
python -m evals.run_eval --live   # same eval tasks on claude-opus-5-5
```

### 3. Full stack with Docker

```bash
cp .env.example .env          # set AWP_LLM_PROVIDER=claude + credentials for real runs
docker compose up --build
```

| URL | What |
|---|---|
| http://localhost:8000/docs | Interactive API docs (OpenAPI) |
| http://localhost:16686 | Jaeger traces |
| http://localhost:9090 | Prometheus |

### 4. Try it

```bash
# Submit a task (tenant is derived from the API key)
curl -s -H "X-API-Key: dev-key" -H "Content-Type: application/json" \
     -d '{"task": "Compute FY2025 revenue by region and send the team a short report."}' \
     http://localhost:8000/v1/runs
# -> {"id": "run_...", "status": "queued", ...}

# Watch it live (Server-Sent Events)
curl -N -H "X-API-Key: dev-key" http://localhost:8000/v1/runs/$RUN_ID/events

# It pauses before send_report: inspect and approve (or reject with a reason)
curl -s -H "X-API-Key: dev-key" http://localhost:8000/v1/runs/$RUN_ID
curl -s -H "X-API-Key: dev-key" -H "X-User: alice" -H "Content-Type: application/json" \
     -d '{"approved": true}' http://localhost:8000/v1/runs/$RUN_ID/approvals

# Per-step trace: tool, args, duration, tokens, cost
curl -s -H "X-API-Key: dev-key" http://localhost:8000/v1/runs/$RUN_ID/trace
curl -s -H "X-API-Key: dev-key" http://localhost:8000/v1/reports
```

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/runs` | `{task, max_steps?, max_total_tokens?, timeout_seconds?, metadata?}` → `202` + run. Optional `Idempotency-Key` header (`200` + same run on retry) |
| `GET` | `/v1/runs` | List the tenant's runs (`?status=awaiting_approval&limit=50`) |
| `GET` | `/v1/runs/{id}` | Status, step, usage, cost, pending approvals, result/error |
| `POST` | `/v1/runs/{id}/approvals` | `{approved, reason?, tool_use_id?}` - decide one or all pending calls; `409` if not awaiting |
| `POST` | `/v1/runs/{id}/cancel` | Cancel a queued, paused or running run (running runs stop at the next step) |
| `GET` | `/v1/runs/{id}/trace` | Per-step trace entries |
| `GET` | `/v1/runs/{id}/events` | SSE stream: history then live events until terminal; supports `Last-Event-ID` |
| `GET` | `/v1/reports` | Reports published by approved `send_report` calls |
| `GET` | `/v1/tools` | Tool definitions (strict JSON schemas) and their approval policy |
| `GET` | `/healthz` `/readyz` `/metrics` | Liveness, readiness (checks Postgres/Redis), Prometheus metrics |

Run lifecycle: `queued → running ⇄ awaiting_approval → succeeded | failed | cancelled`.

## Project layout

```
app/
  agent.py          The durable agent loop (state machine, approvals, budgets, idempotency)
  llm.py            LLM port: Claude adapter, scripted LLM (tests/evals), offline demo planner
  tools/            Tool port + policy/registry, calculator, SQL sandbox, HTTP fetch, send_report
  store/            Run store port + Postgres (CAS, JSONB checkpoints) and in-memory adapters
  infra.py          Job queue + event bus (Redis Streams and in-memory)
  services.py       Use-cases: create / approve / cancel / recover runs
  api.py            HTTP routes, auth, SSE
  worker.py         Worker process: consume, advance, ack, retry, DLQ, recovery sweeper
  domain.py         Run, budgets, trace, events
  pricing.py        Cost estimate from response.usage
  observability.py  Metrics, logging, tracing
  container.py      Composition root (dependency injection)
migrations/         Postgres schema
evals/              Eval cases + harness (offline scripted / live Claude)
tests/              Unit, API, crash-recovery and integration tests
deploy/             Kubernetes manifests, Prometheus config
docs/               Architecture, ADRs, interview guide
```

## Configuration

All settings are environment variables prefixed `AWP_` (see `app/config.py` and
`.env.example`). Key ones: `AWP_LLM_PROVIDER` (`claude`/`demo`), `AWP_CLAUDE_EFFORT`
(`low`…`max`), `AWP_STORE_BACKEND` (`postgres`/`memory`), `AWP_QUEUE_BACKEND` and
`AWP_EVENTS_BACKEND` (`redis`/`memory`), `AWP_MAX_STEPS`, `AWP_MAX_TOTAL_TOKENS`,
`AWP_RUN_TIMEOUT_SECONDS`, `AWP_FETCH_ALLOWLIST`, `AWP_LEASE_TTL_SECONDS`.

<details>
<summary>All 29 settings with their defaults</summary>

From [`app/config.py`](app/config.py):

| Environment variable | Default | Notes |
|---|---|---|
| `AWP_ENV` | `dev` |  |
| `AWP_SERVICE_NAME` | `agent-workflow-platform` |  |
| `AWP_STORE_BACKEND` | `memory` |  |
| `AWP_QUEUE_BACKEND` | `memory` |  |
| `AWP_EVENTS_BACKEND` | `memory` |  |
| `AWP_DATABASE_URL` | `postgresql://awp:awp@localhost:5432/awp` |  |
| `AWP_REDIS_URL` | `redis://localhost:6379/0` |  |
| `AWP_LLM_PROVIDER` | `demo` |  |
| `AWP_CLAUDE_MODEL` | `claude-opus-5-5` |  |
| `AWP_CLAUDE_EFFORT` | `medium` |  |
| `AWP_CLAUDE_MAX_TOKENS` | `16000` |  |
| `AWP_CLAUDE_SERVER_FALLBACK` | `True` |  |
| `AWP_MAX_STEPS` | `12` |  |
| `AWP_MAX_TOTAL_TOKENS` | `400000` |  |
| `AWP_RUN_TIMEOUT_SECONDS` | `300.0` |  |
| `AWP_WORKER_CONCURRENCY` | `4` |  |
| `AWP_LEASE_TTL_SECONDS` | `60.0` |  |
| `AWP_QUEUE_CLAIM_IDLE_MS` | `120000` | must exceed lease TTL (see ADR 0002) |
| `AWP_JOB_MAX_ATTEMPTS` | `3` |  |
| `AWP_RECOVERY_INTERVAL_SECONDS` | `30.0` |  |
| `AWP_TOOL_TIMEOUT_SECONDS` | `15.0` |  |
| `AWP_TOOL_MAX_OUTPUT_CHARS` | `8000` |  |
| `AWP_FETCH_ALLOWLIST` | long, see the file |  |
| `AWP_FETCH_MAX_BYTES` | `500000` |  |
| `AWP_SQL_MAX_ROWS` | `200` |  |
| `AWP_SQL_TIMEOUT_SECONDS` | `2.0` |  |
| `AWP_API_KEYS` | `dev-key:acme,dev-key-2:globex` |  |
| `AWP_OTEL_ENABLED` | `False` |  |
| `AWP_OTEL_ENDPOINT` | `http://localhost:4317` |  |

</details>

## Built with

Python 3.12 · FastAPI · Anthropic Claude API (`claude-opus-5-5`) · PostgreSQL 17 ·
Redis 7 (Streams) · SQLite · OpenTelemetry · Prometheus · Docker · Kubernetes ·
GitHub Actions.

Design decisions are documented in `docs/`.

## Run in a dev container

Needs Docker Desktop and VS Code with the **Dev Containers** extension (or the `devcontainer` CLI).
Open the repo and choose **Reopen in Container**. It installs the dependencies and starts Postgres and Redis next to it, reachable on `localhost`, so the commands below work as-is:

```bash
pytest -q   # includes the integration tests against the real services
```

Ports forwarded to your machine: 8000. The same setup is built and tested in CI (`.github/workflows/devcontainer.yml`).

## Known limits

- The job queue can deliver a message twice. The saved results by key are what make that safe.
- The in-memory queue and store are for tests and demos. They lose everything on restart.
- Cost numbers are estimates; the invoice is the truth.

## Glossary

| Word | Meaning |
|---|---|
| **Run** | One task being carried out, with all its saved state |
| **Checkpoint** | A save point the work can continue from |
| **Lease** | A time-limited claim that says "I am working on this" |
| **Idempotent** | Doing it twice has the same effect as doing it once |
| **SSRF** | Tricking a server into fetching a private internal address |
| **Tenant** | One customer of the platform; they cannot see each other's data |

## License

MIT
