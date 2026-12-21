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

## Built with

Python 3.12 · FastAPI · Anthropic Claude API (`claude-opus-5-5`) · PostgreSQL 17 ·
Redis 7 (Streams) · SQLite · OpenTelemetry · Prometheus · Docker · Kubernetes ·
GitHub Actions.

Designed and directed by Saket Gupta; code largely written with Claude (AI pair-programmer). Design decisions are documented in `docs/`.

## Run in a dev container

Needs Docker Desktop and VS Code with the **Dev Containers** extension (or the `devcontainer` CLI).
Open the repo and choose **Reopen in Container**. It installs the dependencies and starts Postgres and Redis next to it, reachable on `localhost`, so the commands below work as-is:

```bash
pytest -q   # includes the integration tests against the real services
```

Ports forwarded to your machine: 8000. The same setup is built and tested in CI (`.github/workflows/devcontainer.yml`).

## License

MIT
