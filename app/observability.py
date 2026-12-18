"""Structured logging, Prometheus metrics and optional OpenTelemetry tracing."""

from __future__ import annotations

import logging

import structlog
from fastapi import FastAPI
from prometheus_client import Counter, Histogram

REQUESTS = Counter("awp_http_requests_total", "HTTP requests", ["route", "method", "status"])
REQUEST_LATENCY = Histogram(
    "awp_http_request_seconds", "HTTP request latency", ["route"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30),
)
RUNS = Counter("awp_runs_total", "Runs reaching a status", ["status"])
STEPS = Counter("awp_agent_steps_total", "LLM calls made by the agent loop", ["stop_reason"])
LLM_LATENCY = Histogram(
    "awp_llm_call_seconds", "Latency of one Messages API call", buckets=(0.5, 1, 2, 5, 10, 20, 60, 120)
)
TOKENS = Counter("awp_llm_tokens_total", "Tokens consumed", ["kind"])
COST = Counter("awp_llm_cost_usd_total", "Estimated LLM spend in USD")
TOOL_CALLS = Counter("awp_tool_calls_total", "Tool executions", ["tool", "outcome"])
TOOL_LATENCY = Histogram(
    "awp_tool_call_seconds", "Tool execution latency", ["tool"], buckets=(0.01, 0.05, 0.1, 0.5, 1, 5, 15)
)
APPROVALS = Counter("awp_approvals_total", "Human approval decisions", ["decision"])
RESUMES = Counter("awp_runs_resumed_total", "Runs resumed from a checkpoint", ["reason"])
BUDGET_EXCEEDED = Counter("awp_budget_exceeded_total", "Runs stopped by a budget", ["budget"])
LEASE_CONFLICTS = Counter("awp_lease_conflicts_total", "Optimistic-concurrency conflicts on checkpoint")


def configure_logging(env: str) -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    renderer = (
        structlog.processors.JSONRenderer()
        if env == "prod"
        else structlog.dev.ConsoleRenderer(colors=False)
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            renderer,
        ]
    )


def configure_tracing(app: FastAPI, service_name: str, endpoint: str) -> None:
    """Export traces over OTLP (e.g. to Jaeger/Tempo). Requires the `otel` extra."""
    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app)
