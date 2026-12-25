#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["mcp>=2.4,<3", "duckdb>=2.0", "uvicorn"]
# ///
"""The connector as a public web address: atlas_mcp.py plus the limits a shared server needs.

    uv run connector/hosted.py                 # http://127.0.0.1:8080/mcp

The tools and the data are exactly those of atlas_mcp.py. This file adds:
  - a per-client and an overall request rate, answered with 429 when passed
  - a cap on queries running at once; the rest wait briefly, then get a "busy" message
  - a daily allowance of data sent, so nobody can run up a bandwidth bill
  - small request bodies only, and no long-lived streams (every call is one POST and one reply)
  - no request log: neither questions nor addresses are written anywhere
  - daily totals at /stats: connections by assistant, calls by tool, refusals. Counts only, kept in
    memory; scripts/archive_connector_stats.py saves them, because a restart clears them

Settings (environment): PORT, ATLAS_HOST, ATLAS_WAREHOUSE, ATLAS_MEMORY_LIMIT, ATLAS_MAX_QUERIES,
ATLAS_CLIENT_PER_MIN, ATLAS_TOTAL_PER_MIN, ATLAS_MB_PER_DAY, ATLAS_PROXY_HOPS, ATLAS_SHARED_NETS,
ATLAS_HELP_URL (where a browser that opens the address is sent).
"""
from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import json
import os
import re
import threading
import time
from collections import OrderedDict

os.environ.setdefault("ATLAS_MEMORY_LIMIT", "200MB")  # before the import, which reads it

import atlas_mcp as m  # noqa: E402

MAX_BODY = 32 * 1024
# The address's own site icon, which apps and browsers show beside it. Path -> (file in the icons folder, type).
SITE_ICONS = {"/favicon.ico": ("favicon.ico", "image/x-icon"), "/favicon.svg": ("favicon.svg", "image/svg+xml"),
              "/favicon.png": ("icon-128.png", "image/png"), "/apple-touch-icon.png": ("apple-touch-icon.png", "image/png")}
BUSY_WAIT_S = 8
# Claude (web, desktop, phone) calls connectors from Anthropic's servers, so all its users share these
# addresses. They count towards the overall rate only. https://platform.claude.com/docs/en/api/ip-addresses
SHARED_NETS = "160.79.104.0/21,153.61.208.0/20"


class Bucket:
    __slots__ = ("tokens", "at")

    def __init__(self, tokens: float, at: float):
        self.tokens, self.at = tokens, at


class RateLimit:
    """Token buckets: `per_min` requests a minute for each key, with a burst of the same size."""

    def __init__(self, per_min: int, max_keys: int = 10_000, clock=time.monotonic):
        self.per_min, self.max_keys, self.clock = per_min, max_keys, clock
        self.buckets: OrderedDict[str, Bucket] = OrderedDict()

    def allow(self, key: str) -> bool:
        now = self.clock()
        b = self.buckets.pop(key, None) or Bucket(self.per_min, now)
        b.tokens = min(self.per_min, b.tokens + (now - b.at) * self.per_min / 60)
        b.at = now
        ok = b.tokens >= 1
        if ok:
            b.tokens -= 1
        self.buckets[key] = b  # most recently seen last
        while len(self.buckets) > self.max_keys:
            self.buckets.popitem(last=False)
        return ok


def query_gate(slots: int, wait: float = BUSY_WAIT_S):
    sem = threading.BoundedSemaphore(slots)

    @contextlib.contextmanager
    def gate():
        if not sem.acquire(timeout=wait):
            raise m.AtlasError("The Atlas server is busy. Wait a few seconds and try again.")
        try:
            yield
        finally:
            sem.release()

    return gate


class DailyBytes:
    """Bytes sent since midnight UTC, against an allowance."""

    def __init__(self, limit: int, clock=time.time):
        self.limit, self.clock, self.day, self.sent = limit, clock, None, 0

    def _roll(self):
        day = int(self.clock() // 86400)
        if day != self.day:
            self.day, self.sent = day, 0

    def add(self, n: int):
        self._roll()
        self.sent += n

    def spent(self) -> bool:
        self._roll()
        return self.sent >= self.limit


class DailyCounts:
    """How often things happened each UTC day. Counts only: no questions, no arguments, no addresses.

    Keys come from short fixed lists, except the name an assistant gives for itself when it connects
    (its software's name, such as "claude-ai"), which is cut down to plain characters. A day holds at
    most `max_keys` keys, so nobody can fill memory by inventing names; the surplus is counted as "other"."""

    def __init__(self, keep_days: int = 40, max_keys: int = 120, clock=time.time):
        self.keep, self.max_keys, self.clock = keep_days, max_keys, clock
        self.days: dict[str, dict[str, int]] = {}
        self.started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(clock()))

    def add(self, key: str, n: int = 1):
        day = time.strftime("%Y-%m-%d", time.gmtime(self.clock()))
        counts = self.days.setdefault(day, {})
        if key not in counts and len(counts) >= self.max_keys:
            key = key.split(":")[0] + ":other"
        counts[key] = counts.get(key, 0) + n
        for old in sorted(self.days)[:-self.keep]:
            del self.days[old]

    def snapshot(self) -> dict:
        return {"started": self.started, "days": {d: dict(sorted(c.items())) for d, c in sorted(self.days.items())}}


def client_name(raw) -> str:
    """An assistant's own name for itself, reduced to a short plain label."""
    name = re.sub(r"[^a-z0-9._-]+", "-", str(raw or "").lower()).strip("-")[:40]
    return name or "unnamed"


class Front:
    """ASGI wrapper: routes, limits, then the MCP app."""

    def __init__(self, app, client_per_min: int, total_per_min: int, proxy_hops: int = 0,
                 shared_nets: str = SHARED_NETS, mb_per_day: int = 1000, info: dict | None = None,
                 tools: tuple[str, ...] = ()):
        self.app, self.hops, self.info = app, proxy_hops, info or {}
        self.counts, self.tools = DailyCounts(), frozenset(tools)
        self.per_client, self.total = RateLimit(client_per_min), RateLimit(total_per_min, max_keys=1)
        self.bytes = DailyBytes(mb_per_day * 1_000_000)
        folder = m.icon_folder()
        self.icons = {p: ((folder / f).read_bytes(), t) for p, (f, t) in SITE_ICONS.items() if (folder / f).is_file()}
        self.challenge = os.environ.get("ATLAS_OPENAI_CHALLENGE", "").strip()
        self.shared = [ipaddress.ip_network(n.strip()) for n in shared_nets.split(",") if n.strip()]

    def client(self, scope) -> str | None:
        """Rate-limit key for the caller, or None for a shared address. Each proxy we run behind appends
        the address it saw to X-Forwarded-For, so only the last `hops` entries can be believed."""
        raw = (scope.get("client") or ("",))[0]
        if self.hops:
            fwd = b",".join(v for k, v in scope["headers"] if k == b"x-forwarded-for").decode("latin-1")
            seen = [x.strip() for x in fwd.split(",") if x.strip()]
            if len(seen) >= self.hops:
                raw = seen[-self.hops]
        try:
            ip = ipaddress.ip_address(raw)
        except ValueError:
            return "unknown"
        ip = getattr(ip, "ipv4_mapped", None) or ip
        if any(ip in n for n in self.shared):
            return None
        # One IPv6 customer holds a whole /64.
        return str(ip) if ip.version == 4 else str(ipaddress.ip_network((ip, 64), strict=False))

    def tally(self, body: bytes):
        """Count what an accepted request asked for: which assistant connected, which tool was called.
        Only the method, the assistant's name and the tool's name are read; arguments are never looked at."""
        try:
            parsed = json.loads(body)
        except ValueError:
            return self.counts.add("requests:unreadable")
        for msg in (parsed if isinstance(parsed, list) else [parsed])[:20]:
            if not isinstance(msg, dict):
                continue
            method, params = msg.get("method"), msg.get("params")
            params = params if isinstance(params, dict) else {}
            if method == "initialize":
                info = params.get("clientInfo")
                self.counts.add("connections:" + client_name(info.get("name") if isinstance(info, dict) else None))
            elif method == "tools/call":
                name = params.get("name")
                self.counts.add("calls:" + (name if name in self.tools else "unknown"))
            elif method == "tools/list":
                self.counts.add("requests:tools-list")
            elif isinstance(method, str):
                self.counts.add("requests:other")

    @staticmethod
    async def read(receive) -> bytes | None:
        """The whole request body, or None if it is over MAX_BODY. Read before any answer: refusing a request
        whose body is still arriving resets the connection, and the caller never sees why."""
        body, more = b"", True
        while more:
            msg = await receive()
            if msg["type"] != "http.request":
                break
            body += msg.get("body", b"")
            more = msg.get("more_body", False)
            if len(body) > MAX_BODY:
                return None
        return body

    @staticmethod
    async def reply(send, status: int, body: dict, headers=()):
        data = json.dumps(body).encode()
        await send({"type": "http.response.start", "status": status, "headers": [
            (b"content-type", b"application/json"), (b"content-length", str(len(data)).encode()), *headers]})
        await send({"type": "http.response.body", "body": data})

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            return await self.app(scope, receive, send)
        if scope["type"] != "http":
            return
        try:
            body = await asyncio.wait_for(self.read(receive), 10)
        except asyncio.TimeoutError:
            return await self.reply(send, 408, {"error": "The request took too long to arrive."})
        if body is None:
            return await self.reply(send, 413, {"error": "The request is too large."})
        path, method = scope["path"].rstrip("/") or "/", scope["method"]
        # Someone will open the connector's address in a browser: show them the site, not an error.
        accept = next((v for k, v in scope["headers"] if k == b"accept"), b"")
        if method == "GET" and path in ("/", "/mcp") and b"text/html" in accept and self.info.get("help"):
            return await self.reply(send, 302, {"help": self.info["help"]},
                                    [(b"location", self.info["help"].encode()), (b"cache-control", b"no-store")])
        if path in ("/", "/health") and method in ("GET", "HEAD"):
            return await self.reply(send, 200, self.info)
        if path == "/stats" and method in ("GET", "HEAD"):
            return await self.reply(send, 200, {
                "about": "Daily totals for this connector, in UTC. connections: an assistant opened a session, by the "
                         "name it gave. calls: a tool was used. refused: a request was turned away. Counts only; no "
                         "questions or addresses are kept. Totals restart when the server does (see started).",
                **self.counts.snapshot()}, [(b"cache-control", b"no-store")])
        if path in self.icons and method in ("GET", "HEAD") and not self.bytes.spent():
            data, kind = self.icons[path]
            data = b"" if method == "HEAD" else data
            self.bytes.add(len(data))
            await send({"type": "http.response.start", "status": 200, "headers": [
                (b"content-type", kind.encode()), (b"content-length", str(len(data)).encode()),
                (b"cache-control", b"public, max-age=86400")]})
            return await send({"type": "http.response.body", "body": data})
        # OpenAI's plugin directory checks we own this address by reading its code back from here.
        if path == "/.well-known/openai-apps-challenge" and method in ("GET", "HEAD") and self.challenge:
            data = b"" if method == "HEAD" else self.challenge.encode()
            await send({"type": "http.response.start", "status": 200, "headers": [
                (b"content-type", b"text/plain; charset=utf-8"), (b"content-length", str(len(data)).encode())]})
            return await send({"type": "http.response.body", "body": data})
        if path != "/mcp":
            return await self.reply(send, 404, {"error": "Not found. The connector is at /mcp."})
        if method != "POST":  # no streams or sessions to open or close
            return await self.reply(send, 405, {"error": "This is an MCP connector; add its address to an AI assistant.",
                                                "help": self.info.get("help")}, [(b"allow", b"POST")])
        key = self.client(scope)
        # Per-client first, so one noisy client cannot use up everyone's allowance.
        if (key is not None and not self.per_client.allow(key)) or not self.total.allow("all"):
            self.counts.add("refused:rate")
            return await self.reply(send, 429, {"error": "Too many requests. Try again in a minute."}, [(b"retry-after", b"30")])
        if self.bytes.spent():
            self.counts.add("refused:daily-data")
            return await self.reply(send, 429, {"error": "The Atlas server has reached its limit for today. Try again after "
                                                         f"midnight UTC, or use {m.SITE}."}, [(b"retry-after", b"3600")])
        self.tally(body)

        given = False

        async def replay():
            nonlocal given
            if given:
                return await receive()
            given = True
            return {"type": "http.request", "body": body, "more_body": False}

        async def counted(msg):
            self.bytes.add(len(msg.get("body") or b""))
            await send(msg)

        await self.app({**scope, "path": "/mcp", "raw_path": b"/mcp"}, replay, counted)


def make_app(atlas: m.Atlas | None = None, **over):
    from mcp.server.transport_security import TransportSecuritySettings

    env = lambda name, default: int(os.environ.get(name) or default)  # noqa: E731
    atlas = atlas or m.Atlas(m.default_warehouse(), spill=False)
    atlas.districts(), atlas._prefix("x")  # fill the two lazy lookups before callers share them
    server = m.build_server(atlas, gate=query_gate(over.pop("max_queries", env("ATLAS_MAX_QUERIES", 2)),
                                                   over.pop("busy_wait", BUSY_WAIT_S)))
    # Host and Origin checks protect private servers from a visitor's browser. This one is public,
    # read-only and has no accounts, and its host name is the hosting provider's to choose.
    inner = server.streamable_http_app(json_response=True, stateless_http=True, max_request_body_size=MAX_BODY,
                                       transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    opts = {"client_per_min": env("ATLAS_CLIENT_PER_MIN", 120), "total_per_min": env("ATLAS_TOTAL_PER_MIN", 600),
            "mb_per_day": env("ATLAS_MB_PER_DAY", 1000),
            "proxy_hops": env("ATLAS_PROXY_HOPS", 0), "shared_nets": os.environ.get("ATLAS_SHARED_NETS", SHARED_NETS), **over}
    info = {"name": m.NAME, "connector": "/mcp", "data_built": atlas.generated, "tables": len(atlas.tables),
            "site": m.SITE, "help": os.environ.get("ATLAS_HELP_URL") or m.SITE + "/connect.html"}
    tools = tuple(t.name for t in asyncio.run(server.list_tools()))
    return Front(inner, info=info, tools=tools, **opts)


def main() -> None:
    import uvicorn

    uvicorn.run(make_app(), host=os.environ.get("ATLAS_HOST", "127.0.0.1"), port=int(os.environ.get("PORT") or 8080),
                access_log=False, proxy_headers=False, server_header=False, log_level="warning",
                limit_concurrency=200, timeout_keep_alive=15)


if __name__ == "__main__":
    main()
