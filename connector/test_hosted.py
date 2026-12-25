"""Tests for the hosted server.  Run: uv run --with pytest --with mcp --with duckdb --with uvicorn pytest connector/"""
import asyncio
import json
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import atlas_mcp as m  # noqa: E402

pytest.importorskip("mcp.server.mcpserver")  # hosted.py needs mcp 2.x
import hosted as h  # noqa: E402


@pytest.fixture(scope="module")
def atlas():
    return m.Atlas(m.default_warehouse(), spill=False)


@pytest.fixture()
def serve(atlas):
    import uvicorn

    running = []

    def start(**over):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        srv = uvicorn.Server(uvicorn.Config(h.make_app(atlas, **over), host="127.0.0.1", port=port,
                                            log_level="warning", proxy_headers=False))
        t = threading.Thread(target=srv.run, daemon=True)
        t.start()
        while not srv.started:
            assert t.is_alive()
            time.sleep(0.02)
        running.append((srv, t))
        return f"http://127.0.0.1:{port}"

    yield start
    for srv, t in running:
        srv.should_exit = True
        t.join(10)


def ask(url, method="GET", body=None, headers=()):
    data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data, {"content-type": "application/json",
                                             "accept": "application/json, text/event-stream", **dict(headers)}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


LIST = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}


def test_a_real_client_gets_the_same_answers_as_the_local_connector(serve, atlas):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    async def go(url):
        async with streamable_http_client(url) as streams:
            async with ClientSession(streams[0], streams[1]) as s:
                await s.initialize()
                tools = {t.name for t in (await s.list_tools()).tools}
                res = await s.call_tool("compare_districts", {"group_key": "literacy", "indicator": "literacy_ratio_female"})
                return tools, json.loads(res.content[0].text)

    tools, got = asyncio.run(go(serve() + "/mcp"))
    assert len(tools) == 7
    assert got == json.loads(json.dumps(atlas.compare_districts("literacy", "literacy_ratio_female")))


def test_routes(serve):
    u = serve()
    info = json.loads(ask(u + "/")[1])
    assert info["connector"] == "/mcp" and info["tables"] > 100 and ask(u + "/health")[0] == 200
    assert ask(u + "/mcp", "POST", LIST)[0] == 200 and ask(u + "/mcp/", "POST", LIST)[0] == 200
    assert ask(u + "/mcp", "POST", LIST, {"host": "atlas.example.org", "origin": "https://claude.ai"}.items())[0] == 200
    assert ask(u + "/mcp")[0] == 405 and ask(u + "/mcp", "DELETE")[0] == 405
    assert ask(u + "/.well-known/oauth-protected-resource")[0] == 404  # how a client learns there is no sign-in
    assert ask(u + "/mcp", "POST", b"x" * (h.MAX_BODY + 1))[0] == 413


def test_a_browser_is_sent_to_the_site_but_clients_are_not(serve):
    import http.client

    host = serve().removeprefix("http://")
    for path, accept, status in [("/mcp", "text/html,application/xhtml+xml", 302), ("/", "text/html", 302),
                                 ("/mcp", "text/event-stream", 405), ("/health", "text/html", 200)]:
        c = http.client.HTTPConnection(host)
        c.request("GET", path, headers={"accept": accept})
        r = c.getresponse()
        assert r.status == status, path
        assert (r.getheader("location") or "").startswith("https://") == (status == 302)
        c.close()


def test_site_icon(serve):
    u = serve()
    starts = {"favicon.ico": b"\x00\x00\x01\x00", "favicon.png": b"\x89PNG", "apple-touch-icon.png": b"\x89PNG", "favicon.svg": b"<"}
    for name, magic in starts.items():
        code, body = ask(f"{u}/{name}")
        assert code == 200 and body.startswith(magic), name


def test_openai_ownership_code(serve, monkeypatch):
    path = "/.well-known/openai-apps-challenge"
    monkeypatch.delenv("ATLAS_OPENAI_CHALLENGE", raising=False)
    assert ask(serve() + path)[0] == 404
    monkeypatch.setenv("ATLAS_OPENAI_CHALLENGE", "code-123")
    assert ask(serve() + path) == (200, b"code-123")


def test_client_rate_limit(serve):
    u = serve(client_per_min=3) + "/mcp"
    assert [ask(u, "POST", LIST)[0] for _ in range(4)] == [200, 200, 200, 429]
    assert ask(u[:-3] + "health")[0] == 200


def test_refusals_arrive_as_answers_not_dropped_connections(serve):
    from concurrent.futures import ThreadPoolExecutor

    u = serve(client_per_min=5) + "/mcp"
    with ThreadPoolExecutor(10) as pool:  # ask() raises if a connection is reset
        codes = list(pool.map(lambda _: ask(u, "POST", {**LIST, "pad": "x" * 20000})[0], range(300)))
    assert set(codes) == {200, 429} and codes.count(200) <= 6


def test_total_rate_limit_covers_shared_addresses(serve):
    u = serve(client_per_min=1, total_per_min=4, proxy_hops=1) + "/mcp"
    claude = {"x-forwarded-for": "160.79.104.10"}.items()
    assert [ask(u, "POST", LIST, claude)[0] for _ in range(5)] == [200, 200, 200, 200, 429]


def test_daily_data_allowance(serve):
    u = serve(mb_per_day=0) + "/mcp"
    code, body = ask(u, "POST", LIST)
    assert code == 429 and b"today" in body
    now = [0.0]
    d = h.DailyBytes(100, clock=lambda: now[0])
    d.add(99)
    assert not d.spent()
    d.add(1)
    assert d.spent()
    now[0] = 86400
    assert not d.spent()


def hello(name):
    return {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": name, "version": "1"}}}


def test_stats_count_connections_calls_and_refusals_and_nothing_else(serve):
    u = serve(client_per_min=6)
    secret = "SELECT 'a question nobody should be able to read back' AS q"
    assert ask(u + "/mcp", "POST", hello("Claude-AI"))[0] == 200
    assert ask(u + "/mcp", "POST", hello("claude-ai"))[0] == 200
    assert ask(u + "/mcp", "POST", hello("Codex MCP Client"))[0] == 200
    assert ask(u + "/mcp", "POST", LIST)[0] == 200
    call = {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "query_sql", "arguments": {"sql": secret}}}
    assert ask(u + "/mcp", "POST", call)[0] == 200
    assert ask(u + "/mcp", "POST", {**call, "params": {"name": "no_such_tool", "arguments": {}}})[0] == 200
    assert ask(u + "/mcp", "POST", LIST)[0] == 429  # the seventh in a minute
    assert ask(u + "/mcp", "POST", b"not json", {"content-type": "text/plain"}.items())[0] == 429

    code, raw = ask(u + "/stats")
    stats = json.loads(raw)
    (day, counts), = stats["days"].items()
    assert code == 200 and day == time.strftime("%Y-%m-%d", time.gmtime()) and stats["started"].endswith("Z")
    assert counts == {"calls:query_sql": 1, "calls:unknown": 1, "connections:claude-ai": 2,
                      "connections:codex-mcp-client": 1, "refused:rate": 2, "requests:tools-list": 1}
    assert b"nobody" not in raw and b"127.0.0.1" not in raw and b"no_such_tool" not in raw
    assert ask(u + "/stats", "POST", LIST)[0] == 404  # read-only


def test_daily_counts_roll_over_and_stay_bounded():
    now = [0.0]
    c = h.DailyCounts(keep_days=2, max_keys=3, clock=lambda: now[0])
    for name in ["a", "b", "c", "d", "e"]:
        c.add("connections:" + name)
    assert c.days["1970-01-01"] == {"connections:a": 1, "connections:b": 1, "connections:c": 1, "connections:other": 2}
    for day in (1, 2):
        now[0] = day * 86400
        c.add("calls:query_sql")
    assert list(c.snapshot()["days"]) == ["1970-01-02", "1970-01-03"]
    assert h.client_name("  Visual Studio Code/1.2 <script> ") == "visual-studio-code-1.2-script"
    assert h.client_name(None) == "unnamed" and len(h.client_name("x" * 500)) == 40 and h.client_name({"a": 1}) == "a-1"


def test_buckets_refill_and_stay_bounded():
    now = [0.0]
    r = h.RateLimit(60, max_keys=10, clock=lambda: now[0])
    assert sum(r.allow("a") for _ in range(100)) == 60
    now[0] = 5
    assert sum(r.allow("a") for _ in range(100)) == 5
    for i in range(50):
        r.allow(str(i))
    assert len(r.buckets) == 10


@pytest.mark.parametrize("hops,forwarded,expected", [
    (0, "9.9.9.9", "10.0.0.1"),            # not behind a proxy: the header is the caller's own claim
    (1, "9.9.9.9, 203.0.113.7", "203.0.113.7"),  # the forged first entry is ignored
    (2, "203.0.113.7, 10.1.1.1", "203.0.113.7"),
    (1, "", "10.0.0.1"),
    (1, "160.79.104.10", None),
    (1, "::ffff:160.79.104.10", None),
    (1, "2001:db8::1", "2001:db8::/64"),
    (1, "junk", "unknown"),
])
def test_client_address(hops, forwarded, expected):
    f = h.Front(None, 1, 1, proxy_hops=hops)
    assert f.client({"client": ("10.0.0.1", 1), "headers": [(b"x-forwarded-for", forwarded.encode())]}) == expected


def test_busy_message_and_slot_release():
    gate = h.query_gate(1, wait=0.05)
    with gate():
        with pytest.raises(m.AtlasError, match="busy"):
            with gate():
                pass
    with pytest.raises(ZeroDivisionError):
        with gate():
            1 / 0
    with gate():
        pass


def test_no_temporary_files_and_result_size_cap(atlas):
    assert atlas.query_sql("SELECT current_setting('temp_directory') AS d")["rows"] == [{"d": ""}]
    r = atlas.query_sql("SELECT repeat('x', 300000) AS a FROM range(50)", max_rows=50)
    assert r["row_count"] == 3 and r["truncated"] and "KB" in r["note"]
    exact = atlas.query_sql("SELECT * FROM range(150)", max_rows=150)
    assert exact["row_count"] == 150 and not exact["truncated"]
    more = atlas.query_sql("SELECT * FROM range(151)", max_rows=150)
    assert more["row_count"] == 150 and more["truncated"]
