"""HTTP API end-to-end with the in-process worker and the offline demo agent."""

from __future__ import annotations

import json
from typing import Any

from fastapi.testclient import TestClient

from tests.conftest import A, B, wait_status

TASK = {"task": "Build a regional sales report for FY2025 with revenue shares."}


def create(client: TestClient, body: dict[str, Any] | None = None, headers: dict[str, str] | None = None) -> dict:
    resp = client.post("/v1/runs", json=body or TASK, headers=headers or A)
    assert resp.status_code in (200, 202), resp.text
    return resp.json()


def read_sse(client: TestClient, run_id: str, headers: dict[str, str] | None = None) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    with client.stream("GET", f"/v1/runs/{run_id}/events", headers={**A, **(headers or {})}) as resp:
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("text/event-stream")
        current: dict[str, Any] = {}
        for line in resp.iter_lines():
            if line.startswith("id: "):
                current["id"] = line[4:]
            elif line.startswith("event: "):
                current["event"] = line[7:]
            elif line.startswith("data: "):
                current["data"] = json.loads(line[6:])
            elif line == "" and current:
                events.append(current)
                current = {}
    return events


def test_requires_api_key(client: TestClient) -> None:
    assert client.post("/v1/runs", json=TASK).status_code == 401
    assert client.get("/v1/runs", headers={"X-API-Key": "wrong"}).status_code == 401


def test_validation(client: TestClient) -> None:
    assert client.post("/v1/runs", json={"task": "x"}, headers=A).status_code == 422
    assert client.post("/v1/runs", json={**TASK, "max_steps": 0}, headers=A).status_code == 422


def test_full_run_with_approval(client: TestClient) -> None:
    run = create(client)
    assert run["status"] == "queued"
    paused = wait_status(client, run["id"], {"awaiting_approval"})
    assert [p["name"] for p in paused["pending_approvals"]] == ["send_report"]
    assert client.get("/v1/reports", headers=A).json() == []

    resp = client.post(f"/v1/runs/{run['id']}/approvals", json={"approved": True}, headers={**A, "X-User": "alice"})
    assert resp.status_code == 200, resp.text
    done = wait_status(client, run["id"], {"succeeded", "failed"})
    assert done["status"] == "succeeded", done
    assert done["step"] == 4 and done["usage"]["input_tokens"] > 0

    reports = client.get("/v1/reports", headers=A).json()
    assert len(reports) == 1
    assert "794,820.00" in reports[0]["body"] and "| EMEA | 315,230.00 | 39.7% |" in reports[0]["body"]

    trace = client.get(f"/v1/runs/{run['id']}/trace", headers=A).json()
    tools = [t for t in trace if t["kind"] == "tool"]
    assert sorted(t["name"] for t in tools) == ["calculator", "query_sql", "query_sql", "send_report"]
    assert {t["step"] for t in tools if t["name"] != "send_report"} == {1, 2}
    assert next(t for t in tools if t["name"] == "send_report")["approval"] == "approved"
    assert all(t["duration_ms"] >= 0 for t in trace)


def test_reject_flow(client: TestClient) -> None:
    run = create(client)
    wait_status(client, run["id"], {"awaiting_approval"})
    resp = client.post(f"/v1/runs/{run['id']}/approvals", json={"approved": False, "reason": "wrong audience"},
                       headers=A)
    assert resp.status_code == 200
    done = wait_status(client, run["id"], {"succeeded", "failed"})
    assert done["status"] == "succeeded" and "rejected" in done["result"]
    assert client.get("/v1/reports", headers=A).json() == []


def test_sse_stream_and_resume(client: TestClient) -> None:
    run = create(client)
    wait_status(client, run["id"], {"awaiting_approval"})
    client.post(f"/v1/runs/{run['id']}/approvals", json={"approved": True}, headers=A)
    wait_status(client, run["id"], {"succeeded"})

    events = read_sse(client, run["id"])
    types = [e["event"] for e in events]
    assert types[0] == "run.queued" and types[-1] == "run.succeeded"
    for expected in ("run.running", "llm.response", "tool.started", "tool.finished",
                     "run.awaiting_approval", "approval.decided"):
        assert expected in types
    assert events[-1]["data"]["data"]["steps"] == 4

    # Reconnect with Last-Event-ID: only events after it are replayed.
    resumed = read_sse(client, run["id"], {"Last-Event-ID": events[-3]["id"]})
    assert [e["id"] for e in resumed] == [e["id"] for e in events[-2:]]


def test_events_stream_live_until_terminal(client: TestClient) -> None:
    # Subscribe before the run finishes: the stream follows it through approval.
    run = create(client)
    wait_status(client, run["id"], {"awaiting_approval"})
    client.post(f"/v1/runs/{run['id']}/approvals", json={"approved": True}, headers=A)
    events = read_sse(client, run["id"])
    assert events[-1]["event"] == "run.succeeded"


def test_tenant_isolation(client: TestClient) -> None:
    run = create(client)
    wait_status(client, run["id"], {"awaiting_approval"})
    rid = run["id"]
    assert client.get(f"/v1/runs/{rid}", headers=B).status_code == 404
    assert client.get(f"/v1/runs/{rid}/trace", headers=B).status_code == 404
    assert client.get(f"/v1/runs/{rid}/events", headers=B).status_code == 404
    assert client.post(f"/v1/runs/{rid}/approvals", json={"approved": True}, headers=B).status_code == 404
    assert client.post(f"/v1/runs/{rid}/cancel", headers=B).status_code == 404
    assert client.get("/v1/runs", headers=B).json() == []
    assert [r["id"] for r in client.get("/v1/runs", headers=A).json()] == [rid]
    # Tenant B's own runs are invisible to tenant A.
    other = create(client, headers=B)
    assert client.get(f"/v1/runs/{other['id']}", headers=A).status_code == 404


def test_cancel_and_conflicts(client: TestClient) -> None:
    run = create(client)
    rid = run["id"]
    wait_status(client, rid, {"awaiting_approval"})
    assert client.post(f"/v1/runs/{rid}/approvals", json={"approved": True, "tool_use_id": "nope"},
                       headers=A).status_code == 404
    resp = client.post(f"/v1/runs/{rid}/cancel", headers=A)
    assert resp.status_code == 202 and resp.json()["status"] == "cancelled"
    assert client.post(f"/v1/runs/{rid}/cancel", headers=A).status_code == 409
    assert client.post(f"/v1/runs/{rid}/approvals", json={"approved": True}, headers=A).status_code == 409
    assert client.get("/v1/runs?status=cancelled", headers=A).json()[0]["id"] == rid


def test_idempotency_key(client: TestClient) -> None:
    h = {**A, "Idempotency-Key": "abc-123"}
    first = client.post("/v1/runs", json=TASK, headers=h)
    second = client.post("/v1/runs", json=TASK, headers=h)
    assert first.status_code == 202 and second.status_code == 200
    assert first.json()["id"] == second.json()["id"]


def test_budget_limits_are_capped(client: TestClient) -> None:
    run = create(client, {**TASK, "max_steps": 99, "timeout_seconds": 3600})
    assert run["budgets"]["max_steps"] == 12 and run["budgets"]["timeout_seconds"] == 300


def test_non_demo_task_finishes_without_tools(client: TestClient) -> None:
    run = create(client, {"task": "Write a haiku about queues"})
    done = wait_status(client, run["id"], {"succeeded"})
    assert "AWP_LLM_PROVIDER=claude" in done["result"]


def test_tools_listing_exposes_policy(client: TestClient) -> None:
    tools = {t["name"]: t for t in client.get("/v1/tools", headers=A).json()}
    assert set(tools) == {"calculator", "fetch_url", "query_sql", "send_report"}
    assert tools["send_report"]["requires_approval"] is True
    assert tools["query_sql"]["requires_approval"] is False


def test_ops_endpoints(client: TestClient) -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").json()["ready"] is True
    create(client)
    metrics = client.get("/metrics").text
    assert "awp_runs_total" in metrics and "awp_http_requests_total" in metrics
    assert client.get("/healthz").headers["X-Request-ID"]
