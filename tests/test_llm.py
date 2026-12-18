"""ClaudeLLM request/response contract, verified against a mocked HTTP transport.

No network and no API key: we intercept the SDK's HTTP request and assert the wire
format the Messages API expects for claude-opus-5-5.
"""

from __future__ import annotations

import json
from typing import Any

import httpx2
import pytest
from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient

from app.config import Settings
from app.llm import ClaudeLLM, LLMPermanentError
from app.store.memory import MemoryRunStore
from app.tools import build_registry

THINKING = {"type": "thinking", "thinking": "", "signature": "sig-abc"}
TOOL_USE = {"type": "tool_use", "id": "toolu_1", "name": "calculator", "input": {"expression": "2+2"}}


def make_llm(handler: Any, monkeypatch: pytest.MonkeyPatch) -> ClaudeLLM:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
    llm = ClaudeLLM("claude-opus-5-5", "medium", 16_000)
    llm._client = AsyncAnthropic(
        api_key="test-key", max_retries=0,
        http_client=DefaultAsyncHttpxClient(transport=httpx2.MockTransport(handler)),
    )
    return llm


async def test_request_shape_and_response_round_trip(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["body"] = json.loads(request.content)
        seen["beta"] = request.headers.get("anthropic-beta", "")
        return httpx2.Response(200, json={
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-5",
            "content": [THINKING, TOOL_USE], "stop_reason": "tool_use", "stop_sequence": None,
            "usage": {"input_tokens": 100, "output_tokens": 20, "cache_read_input_tokens": 50,
                      "cache_creation_input_tokens": 0},
        })

    llm = make_llm(handler, monkeypatch)
    tools = build_registry(Settings(), sink=MemoryRunStore()).api_definitions()
    resp = await llm.complete(system="sys", messages=[{"role": "user", "content": "hi"}], tools=tools)

    body = seen["body"]
    assert body["model"] == "claude-opus-5-5"
    assert body["thinking"] == {"type": "adaptive"}
    assert body["output_config"] == {"effort": "medium"}
    assert body["tool_choice"] == {"type": "auto"}
    assert body["fallbacks"] == "default" and "server-side-fallback-2026-07-01" in seen["beta"]
    assert body["system"][0]["cache_control"] == {"type": "ephemeral"}
    assert all(t["strict"] is True and t["input_schema"]["additionalProperties"] is False for t in body["tools"])
    assert "budget_tokens" not in json.dumps(body)

    # The assistant content comes back exactly as sent, ready to append unchanged.
    assert resp.content == [THINKING, TOOL_USE]
    assert resp.stop_reason == "tool_use"
    assert resp.usage.cache_read_input_tokens == 50 and resp.usage.total == 170


async def test_bad_request_is_permanent(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(400, json={"type": "error", "error": {"type": "invalid_request_error",
                                                                     "message": "bad"}})

    llm = make_llm(handler, monkeypatch)
    with pytest.raises(LLMPermanentError, match="BadRequestError"):
        await llm.complete(system="s", messages=[{"role": "user", "content": "x"}], tools=[])


async def test_refusal_category_is_surfaced(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={
            "id": "msg_2", "type": "message", "role": "assistant", "model": "claude-opus-5-5", "content": [],
            "stop_reason": "refusal", "stop_sequence": None,
            "stop_details": {"type": "refusal", "category": "cyber", "explanation": "x"},
            "usage": {"input_tokens": 5, "output_tokens": 0},
        })

    resp = await make_llm(handler, monkeypatch).complete(system="s", messages=[{"role": "user", "content": "x"}],
                                                         tools=[])
    assert resp.stop_reason == "refusal" and resp.refusal_category == "cyber"
