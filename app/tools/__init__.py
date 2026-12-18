"""Built-in tools and the registry factory."""

from __future__ import annotations

from app.config import Settings
from app.tools.base import Tool, ToolContext, ToolError, ToolPolicy, ToolRegistry
from app.tools.calculator import CalculatorTool
from app.tools.http_fetch import HttpFetchTool
from app.tools.report import ReportSink, SendReportTool
from app.tools.sql import SqlQueryTool

__all__ = [
    "Tool",
    "ToolContext",
    "ToolError",
    "ToolPolicy",
    "ToolRegistry",
    "build_registry",
]


def build_registry(settings: Settings, sink: ReportSink, extra: list[Tool] | None = None) -> ToolRegistry:
    tools: list[Tool] = [
        CalculatorTool(),
        HttpFetchTool(settings.fetch_hosts(), settings.fetch_max_bytes, settings.tool_timeout_seconds),
        SqlQueryTool(settings.sql_max_rows, settings.sql_timeout_seconds),
        SendReportTool(sink),
        *(extra or []),
    ]
    return ToolRegistry(tools, settings.tool_timeout_seconds, settings.tool_max_output_chars)
