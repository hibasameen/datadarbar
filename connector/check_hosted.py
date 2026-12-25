#!/usr/bin/env python3
"""Check a running hosted connector from outside:  python3 connector/check_hosted.py https://mcp.adaad.org

Asks real questions, confirms it refuses what it should, then sends about 150 quick requests with forged addresses to
confirm the per-caller limit holds. That last step uses up your own allowance for a minute.

Add --expect app/data/warehouse/catalog.json to confirm the server carries that release and not an older one."""
import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

base = sys.argv[1].rstrip("/").removesuffix("/mcp")
failed = 0


def call(method="tools/list", params=None, headers=None):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}).encode()
    req = urllib.request.Request(base + "/mcp", body, {"content-type": "application/json", "user-agent": "atlas-check",
                                                       "accept": "application/json, text/event-stream", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, {}


def tool(name, **args):
    code, out = call("tools/call", {"name": name, "arguments": args})
    return json.loads(out["result"]["content"][0]["text"]) if code == 200 else {"error": f"HTTP {code}"}


def check(label, ok, detail=""):
    global failed
    failed += not ok
    print(("ok    " if ok else "FAIL  ") + label + (f"  ({detail})" if detail else ""))


info = json.loads(urllib.request.urlopen(urllib.request.Request(base + "/health", headers={"user-agent": "atlas-check"}), timeout=40).read())
check("server is up", info.get("connector") == "/mcp", f"{info.get('tables')} tables, data built {info.get('data_built')}")
if "--expect" in sys.argv:
    with open(sys.argv[sys.argv.index("--expect") + 1], encoding="utf-8") as f:
        want = json.load(f)
    check("carries this release", (info.get("tables"), info.get("data_built")) == (len(want["tables"]), want["generated"]),
          f"expected {len(want['tables'])} tables, data built {want['generated']}")
check("lists its 7 tools", len(call()[1]["result"]["tools"]) == 7)
t = time.time()
rows = tool("compare_districts", group_key="literacy", indicator="literacy_ratio_female", limit=3).get("rows", [])
check("ranks districts", len(rows) == 3, f"{', '.join(r['district'] for r in rows)}; {time.time() - t:.1f}s")
check("runs SQL", tool("query_sql", sql="SELECT count(*) AS n FROM mpi_districts").get("rows", [{}])[0].get("n", 0) > 100)
for label, sql in [("refuses to read files", "SELECT * FROM read_text('/etc/passwd')"), ("refuses changes", "DROP VIEW mpi_districts")]:
    err = tool("query_sql", sql=sql).get("error", "")
    check(label, bool(err) and not err.startswith("HTTP"), err[:60])
stats = json.loads(urllib.request.urlopen(urllib.request.Request(base + "/stats", headers={"user-agent": "atlas-check"}), timeout=40).read())
today = stats.get("days", {}).get(time.strftime("%Y-%m-%d", time.gmtime()), {})
check("counts its use at /stats", today.get("calls:query_sql", 0) >= 3, f"since {stats.get('started')}; these checks are counted too")
with ThreadPoolExecutor(10) as pool:
    codes = list(pool.map(lambda i: call(headers={"x-forwarded-for": f"198.51.{i // 250}.{i % 250 + 1}",
                                                  "fly-client-ip": f"198.51.100.{i % 250 + 1}"})[0], range(150)))
check("limits a caller who forges addresses", 429 in codes, f"{codes.count(200)} answered, {codes.count(429)} refused")
sys.exit(bool(failed))
