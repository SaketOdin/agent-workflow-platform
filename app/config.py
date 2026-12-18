"""Typed configuration loaded from environment variables (12-factor)."""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

Effort = Literal["low", "medium", "high", "xhigh", "max"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="AWP_", extra="ignore")

    env: Literal["dev", "test", "prod"] = "dev"
    service_name: str = "agent-workflow-platform"

    # --- Backends: "memory" runs everything in-process (tests, demos);
    # "postgres"/"redis" are the production backends started by docker-compose.
    store_backend: Literal["memory", "postgres"] = "memory"
    queue_backend: Literal["memory", "redis"] = "memory"
    events_backend: Literal["memory", "redis"] = "memory"

    database_url: str = "postgresql://awp:awp@localhost:5432/awp"
    redis_url: str = "redis://localhost:6379/0"

    # --- LLM. "demo" is a deterministic offline planner so the whole stack runs
    # with no API key; "claude" calls the Messages API.
    llm_provider: Literal["claude", "demo"] = "demo"
    claude_model: str = "claude-opus-5-5"
    claude_effort: Effort = "medium"
    claude_max_tokens: int = 16000
    claude_server_fallback: bool = True

    # --- Run budgets: server-wide ceilings. A request may ask for less, never more.
    max_steps: int = 12
    max_total_tokens: int = 400_000
    run_timeout_seconds: float = 300.0

    # --- Durable execution
    worker_concurrency: int = 4
    lease_ttl_seconds: float = 60.0
    queue_claim_idle_ms: int = 120_000  # must exceed lease TTL (see ADR 0002)
    job_max_attempts: int = 3
    recovery_interval_seconds: float = 30.0

    # --- Tool policy
    tool_timeout_seconds: float = 15.0
    tool_max_output_chars: int = 8_000
    fetch_allowlist: str = "en.wikipedia.org,api.github.com,raw.githubusercontent.com,example.com"
    fetch_max_bytes: int = 500_000
    sql_max_rows: int = 200
    sql_timeout_seconds: float = 2.0

    # Comma-separated "api_key:tenant_id" pairs. In production these come from a
    # secrets manager / identity provider; see docs/ARCHITECTURE.md.
    api_keys: str = Field(default="dev-key:acme,dev-key-2:globex")

    otel_enabled: bool = False
    otel_endpoint: str = "http://localhost:4317"

    def api_key_map(self) -> dict[str, str]:
        pairs = (p.split(":", 1) for p in self.api_keys.split(",") if ":" in p)
        return {k.strip(): t.strip() for k, t in pairs}

    def fetch_hosts(self) -> set[str]:
        return {h.strip().lower() for h in self.fetch_allowlist.split(",") if h.strip()}


@lru_cache
def get_settings() -> Settings:
    return Settings()
