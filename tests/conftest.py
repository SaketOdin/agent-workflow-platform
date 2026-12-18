from __future__ import annotations

import time
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.container import Container, build_container
from app.domain import CreateRunRequest, Run
from app.llm import LLM, ScriptedLLM, ScriptedTurn
from app.main import create_app
from app.store.base import RunStore
from app.store.memory import MemoryRunStore
from app.tools import Tool, build_registry


def make_settings(**overrides: Any) -> Settings:
    base: dict[str, Any] = dict(
        env="test",
        store_backend="memory",
        queue_backend="memory",
        events_backend="memory",
        llm_provider="demo",
        api_keys="key-a:tenant-a,key-b:tenant-b",
        worker_concurrency=2,
    )
    base.update(overrides)
    return Settings(**base)


@pytest.fixture
def settings() -> Settings:
    return make_settings()


class FakeClock:
    def __init__(self, start: float = 1_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def make_container(
    turns: list[ScriptedTurn] | None = None,
    *,
    llm: LLM | None = None,
    settings: Settings | None = None,
    store: RunStore | None = None,
    extra_tools: list[Tool] | None = None,
    clock: Any = time.time,
) -> Container:
    settings = settings or make_settings()
    store = store or MemoryRunStore()
    llm = llm or ScriptedLLM(turns or [])
    tools = build_registry(settings, sink=store, extra=extra_tools)
    return build_container(settings, llm=llm, store=store, tools=tools, clock=clock)


async def start_run(container: Container, task: str = "Analyse sales", tenant: str = "tenant-a", **kw: Any) -> Run:
    run, _ = await container.runs.create_run(tenant, CreateRunRequest(task=task, **kw))
    return run


@pytest.fixture
def client(settings: Settings) -> Iterator[TestClient]:
    with TestClient(create_app(settings)) as c:
        yield c


A = {"X-API-Key": "key-a"}
B = {"X-API-Key": "key-b"}


def wait_status(client: TestClient, run_id: str, statuses: set[str], timeout: float = 10.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    body: dict[str, Any] = {}
    while time.monotonic() < deadline:
        body = client.get(f"/v1/runs/{run_id}", headers=A).json()
        if body["status"] in statuses:
            return body
        time.sleep(0.02)
    raise AssertionError(f"run never reached {statuses}; last: {body}")
