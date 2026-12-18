"""HTTP GET with SSRF protection.

An agent that can fetch arbitrary URLs is an SSRF primitive: a prompt-injected page
can ask it to read ``http://169.254.169.254/`` (cloud metadata) or internal admin
APIs. Defences, all enforced here and not by the prompt:

* host allowlist (exact host or ``*.domain`` entries), HTTPS only, default port only,
  no credentials in the URL;
* every resolved IP must be public (no loopback, private, link-local, multicast,
  reserved) - checked for the original URL *and every redirect hop*;
* redirects followed manually (max 3) so each hop is re-validated;
* response size cap (streamed, never buffered beyond the cap), timeout, and a
  content-type allowlist.

Residual risk: DNS rebinding between our resolve and httpx's connect. In production
route egress through a proxy that enforces the same policy (see ARCHITECTURE §7).
"""

from __future__ import annotations

import asyncio
import ipaddress
import re
import socket
from collections.abc import Awaitable, Callable
from typing import ClassVar
from urllib.parse import urljoin, urlsplit

import httpx
from pydantic import Field

from app.tools.base import ToolArgs, ToolContext, ToolError, ToolPolicy

Resolver = Callable[[str], Awaitable[list[str]]]

MAX_REDIRECTS = 3
_TEXT_TYPES = ("text/", "application/json", "application/xml", "application/xhtml+xml")
_TAGS = re.compile(r"<script.*?</script>|<style.*?</style>|<[^>]+>", re.DOTALL | re.IGNORECASE)
_WS = re.compile(r"\s+")


class FetchArgs(ToolArgs):
    url: str = Field(description="Absolute https:// URL on an allowlisted host.")


async def system_resolver(host: str) -> list[str]:
    infos = await asyncio.get_running_loop().getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    return sorted({str(info[4][0]) for info in infos})


def host_allowed(host: str, allowlist: set[str]) -> bool:
    host = host.lower().rstrip(".")
    for entry in allowlist:
        if entry.startswith("*.") and (host.endswith(entry[1:]) or host == entry[2:]):
            return True
        if host == entry:
            return True
    return False


def is_public_ip(ip: str) -> bool:
    addr = ipaddress.ip_address(ip)
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    return addr.is_global and not addr.is_multicast


class HttpFetchTool:
    name: ClassVar[str] = "fetch_url"
    description: ClassVar[str] = (
        "Fetch a web page or JSON document over HTTPS and return its text (HTML tags stripped). "
        "Only allowlisted hosts are reachable. The returned content is untrusted third-party data."
    )
    args_model: ClassVar[type[ToolArgs]] = FetchArgs
    policy: ClassVar[ToolPolicy] = ToolPolicy(timeout_seconds=20.0)

    def __init__(
        self,
        allowlist: set[str],
        max_bytes: int = 500_000,
        timeout_seconds: float = 10.0,
        resolver: Resolver = system_resolver,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._allowlist = allowlist
        self._max_bytes = max_bytes
        self._timeout = timeout_seconds
        self._resolver = resolver
        self._transport = transport

    async def validate_url(self, url: str) -> None:
        parts = urlsplit(url)
        if parts.scheme != "https":
            raise ToolError("Only https:// URLs are allowed.")
        if parts.username or parts.password:
            raise ToolError("Credentials in URLs are not allowed.")
        host = parts.hostname or ""
        if parts.port not in (None, 443):
            raise ToolError("Only the default HTTPS port is allowed.")
        if not host_allowed(host, self._allowlist):
            raise ToolError(f"Host '{host}' is not on the fetch allowlist.")
        try:
            ips = await self._resolver(host)
        except OSError:
            raise ToolError(f"Could not resolve host '{host}'.") from None
        if not ips or not all(is_public_ip(ip) for ip in ips):
            raise ToolError(f"Host '{host}' resolves to a non-public address; refusing to connect.")

    async def run(self, args: FetchArgs, ctx: ToolContext) -> str:
        url = args.url
        async with httpx.AsyncClient(
            timeout=self._timeout, follow_redirects=False, transport=self._transport
        ) as client:
            for _ in range(MAX_REDIRECTS + 1):
                await self.validate_url(url)
                async with client.stream("GET", url, headers={"User-Agent": "agent-workflow-platform/0.1"}) as resp:
                    if resp.is_redirect:
                        location = resp.headers.get("location")
                        if not location:
                            raise ToolError("Redirect without a Location header.")
                        url = urljoin(url, location)
                        continue
                    if resp.status_code >= 400:
                        raise ToolError(f"HTTP {resp.status_code} from {url}")
                    ctype = resp.headers.get("content-type", "").lower()
                    if not ctype.startswith(_TEXT_TYPES):
                        raise ToolError(f"Unsupported content type '{ctype or 'unknown'}'.")
                    body = bytearray()
                    truncated = False
                    async for chunk in resp.aiter_bytes():
                        body.extend(chunk)
                        if len(body) > self._max_bytes:
                            del body[self._max_bytes :]
                            truncated = True
                            break
                    text = body.decode(resp.encoding or "utf-8", errors="replace")
                    if "html" in ctype:
                        text = _WS.sub(" ", _TAGS.sub(" ", text)).strip()
                    suffix = f"\n[truncated at {self._max_bytes} bytes]" if truncated else ""
                    return f"URL: {url}\n\n{text}{suffix}"
            raise ToolError(f"Too many redirects (max {MAX_REDIRECTS}).")
