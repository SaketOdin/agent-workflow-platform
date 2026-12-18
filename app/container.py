"""Composition root: builds concrete adapters from settings (dependency injection).

This is the only module that knows which implementation backs each port. Tests
and evals pass their own ``llm`` / ``tools`` (scripted LLM, crash-injecting store)
and get the exact production wiring for everything else.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass

from redis.asyncio import Redis

from app.agent import AgentRunner
from app.config import Settings
from app.infra import EventBus, JobQueue, MemoryEventBus, MemoryQueue, RedisEventBus, RedisStreamQueue
from app.llm import LLM, ClaudeLLM, DemoLLM
from app.services import RunService
from app.store.base import RunStore
from app.store.memory import MemoryRunStore
from app.store.postgres import PostgresRunStore
from app.tools import ToolRegistry, build_registry


@dataclass
class Container:
    settings: Settings
    store: RunStore
    queue: JobQueue
    events: EventBus
    llm: LLM
    tools: ToolRegistry
    runner: AgentRunner
    runs: RunService
    redis: Redis | None = None

    async def start(self) -> None:
        await self.store.start()

    async def close(self) -> None:
        await self.store.close()
        if self.redis is not None:
            await self.redis.aclose()


def build_llm(settings: Settings) -> LLM:
    if settings.llm_provider == "claude":
        return ClaudeLLM(
            settings.claude_model, settings.claude_effort, settings.claude_max_tokens, settings.claude_server_fallback
        )
    return DemoLLM()


def build_container(
    settings: Settings,
    *,
    llm: LLM | None = None,
    store: RunStore | None = None,
    tools: ToolRegistry | None = None,
    clock: Callable[[], float] = time.time,
) -> Container:
    needs_redis = "redis" in (settings.queue_backend, settings.events_backend)
    redis = Redis.from_url(settings.redis_url) if needs_redis else None

    if store is None:
        store = (
            PostgresRunStore(settings.database_url) if settings.store_backend == "postgres" else MemoryRunStore()
        )
    queue: JobQueue = (
        RedisStreamQueue(redis, settings.queue_claim_idle_ms)
        if settings.queue_backend == "redis" and redis
        else MemoryQueue()
    )
    events: EventBus = (
        RedisEventBus(redis) if settings.events_backend == "redis" and redis else MemoryEventBus()
    )
    llm = llm or build_llm(settings)
    tools = tools or build_registry(settings, sink=store)
    runner = AgentRunner(settings, store, llm, tools, events, clock=clock)
    return Container(
        settings=settings,
        store=store,
        queue=queue,
        events=events,
        llm=llm,
        tools=tools,
        runner=runner,
        runs=RunService(settings, store, queue, events, model=llm.model),
        redis=redis,
    )
