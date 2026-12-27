#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = ["mcp>=1.2", "duckdb>=1.2"]
# ///
"""Pakistan Data Atlas MCP server.

A read-only connector over the site's public warehouse (app/data/warehouse):
the same Parquet files and catalog.json that the SQL console at /query.html
uses. Nothing here knows about Pakistan; everything it says about a table
comes from catalog.json, so the connector and the site cannot drift apart.

Run locally (stdio, for Claude Desktop / Claude Code / Codex):
    uv run connector/atlas_mcp.py
Try it over HTTP on this machine (a public server should run hosted.py, which adds limits):
    uv run connector/atlas_mcp.py --http            # 127.0.0.1:8000/mcp

The warehouse folder is taken from --warehouse, then $ATLAS_WAREHOUSE, then
../warehouse (inside the packed desktop extension), then ../app/data/warehouse.

With none of those present (the file was run on its own, for example straight from
its URL), the server reads the site's public warehouse instead: catalog.json at start,
then each Parquet table the first time a question needs it, kept in a local cache
($ATLAS_CACHE, default ~/.cache/pakistan-data-atlas). $ATLAS_URL overrides the address.
"""
from __future__ import annotations

import argparse
import base64
import contextlib
import datetime as _dt
import difflib
import json
import math
import os
import re
import shutil
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import duckdb

SITE = "https://atlas.adaad.org"
WAREHOUSE_URL = os.environ.get("ATLAS_URL") or SITE + "/data/warehouse"
NAME = "Pakistan Data Atlas"
MAX_ROWS_HARD = 1000
MAX_RESULT_BYTES = 1_000_000  # of JSON, per query_sql call: a few huge cells can outweigh any row cap
QUERY_TIMEOUT_S = 20
MEMORY_LIMIT = os.environ.get("ATLAS_MEMORY_LIMIT", "512MB")

INSTRUCTIONS = f"""{NAME} ({SITE}) is an open warehouse of Pakistan statistics: \
district and tehsil indicators from the census and household surveys, plus trade, \
budget, national accounts, energy, climate, schools, health, crime and courts tables.

How to use it:
- For a district fact, use district_profile or compare_districts; find indicator keys with search_indicators.
- For anything else, use list_tables, then describe_table, then query_sql (DuckDB SQL, SELECT only).
- For a map, the shapes are here: FROM district_boundaries b LEFT JOIN a subquery f that holds one row per district \
(choose the indicator and year inside it). Join ON list_contains(string_split(f.district_code, ' '), b.district_code), \
as one figure can cover several codes, else on district_key. Select svg_path with max_rows=200, then draw all 156 districts on viewBox 0 0 1000 911, grey where there is no value. \
Do not ask the user for a boundary file. Rank and add up on the source table, not after that join.
- ALWAYS read describe_table's `notes` before aggregating a table: they record double-counting traps, \
suppressed cells, boundary changes and unit quirks that are not visible in the columns.
- Survey estimates carry a sample size (n_obs) and a small-sample flag (low_n = 1 means unreliable, n < 30). \
Report the flag with the number; do not rank or quote low_n values as if they were firm.
- A missing value means not collected or suppressed, never zero.
- Cite the original source named in each result, and {NAME} as the compiler. Each table has its own licence; \
some sources (for example State Bank of Pakistan) restrict commercial reuse.
"""


def _norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip()


def _json_safe(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return None if (math.isnan(v) or math.isinf(v)) else v
    if isinstance(v, (list, tuple)):
        return [_json_safe(x) for x in v]
    if isinstance(v, dict):
        return {str(k): _json_safe(x) for k, x in v.items()}
    if isinstance(v, (_dt.date, _dt.datetime, _dt.time)):
        return v.isoformat()
    try:
        f = float(v)  # Decimal and numpy scalars
        return None if (math.isnan(f) or math.isinf(f)) else f
    except (TypeError, ValueError):
        return str(v)


class AtlasError(ValueError):
    """An error whose message is safe and useful to show the model."""


class RemoteWarehouse:
    """The site's public warehouse, mirrored on demand into a local cache.

    The catalogue is fetched at start (falling back to the cached copy when offline). A table's
    Parquet file is fetched the first time it is needed and kept under a folder named for the
    catalogue's build date, so a new release on the site is picked up at the next start."""

    def __init__(self, base_url: str = WAREHOUSE_URL, cache: str | os.PathLike | None = None):
        self.base = base_url.rstrip("/")
        self.cache = Path(cache or os.environ.get("ATLAS_CACHE") or Path.home() / ".cache" / "pakistan-data-atlas")
        self.cache.mkdir(parents=True, exist_ok=True)
        cat = self.cache / "catalog.json"
        try:
            cat.write_bytes(self._get("catalog.json", timeout=20))
        except OSError as e:
            if not cat.exists():
                raise SystemExit(f"{NAME}: could not reach {self.base}/catalog.json ({e}) and there is no cached copy.")
            print(f"{NAME}: offline ({e}); using the cached catalogue.", file=sys.stderr)
        self.catalog = json.loads(cat.read_text(encoding="utf-8"))
        gen = re.sub(r"[^0-9A-Za-z._-]", "_", str(self.catalog.get("generated") or "unversioned"))
        self.dir = self.cache / gen
        self.dir.mkdir(exist_ok=True)
        for old in self.cache.iterdir():  # earlier releases
            if old.is_dir() and old != self.dir:
                shutil.rmtree(old, ignore_errors=True)

    def _get(self, name: str, timeout: float = 120) -> bytes:
        req = urllib.request.Request(f"{self.base}/{name}", headers={"User-Agent": "pakistan-data-atlas-mcp"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read()

    def fetch(self, file: str) -> Path:
        if not re.fullmatch(r"[A-Za-z0-9_.-]+\.parquet", file):
            raise AtlasError(f"Unexpected file name in the catalogue: {file!r}")
        dest = self.dir / file
        if not dest.exists():
            try:
                data = self._get(file)
            except OSError as e:
                raise AtlasError(f"Could not download {file} from {self.base} ({e}). Check the connection and try again.") from None
            if data[:4] != b"PAR1" or data[-4:] != b"PAR1":
                raise AtlasError(f"{self.base}/{file} did not return a Parquet file.")
            part = dest.with_suffix(".part")
            part.write_bytes(data)
            os.replace(part, dest)
        return dest


class Atlas:
    def __init__(self, warehouse: str | os.PathLike | RemoteWarehouse, spill: bool = True):
        """spill=False keeps large sorts and joins from writing temporary files (for a shared server)."""
        self.remote = warehouse if isinstance(warehouse, RemoteWarehouse) else None
        if self.remote:
            self.dir, self.catalog = self.remote.dir.resolve(), self.remote.catalog
        else:
            self.dir = Path(warehouse).resolve()
            cat_path = self.dir / "catalog.json"
            if not cat_path.exists():
                raise FileNotFoundError(f"No catalog.json in {self.dir}")
            self.catalog = json.loads(cat_path.read_text(encoding="utf-8"))
        self.tables = {t["name"]: t for t in self.catalog["tables"]}
        for name in self.tables:
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                raise ValueError(f"Unsafe table name in catalog: {name!r}")
        self.generated = self.catalog.get("generated")
        self.con = duckdb.connect(":memory:")
        self._ready: set[str] = set()
        self._load_lock = threading.Lock()
        self._mention = re.compile(r"\b(" + "|".join(sorted(map(re.escape, self.tables), key=len, reverse=True)) + r")\b") \
            if self.tables else None
        if not self.remote:  # a local warehouse is registered whole; a table with no file is dropped
            for name in [n for n, t in self.tables.items() if not (self.dir / t["file"]).exists()]:
                del self.tables[name]
            self._ensure(self.tables)
        # Lock the engine down: no files outside the warehouse, no network, no config changes.
        d = str(self.dir).replace("'", "''")
        self.con.execute(f"SET allowed_directories=['{d}']")
        if not spill:
            self.con.execute("SET temp_directory=''")
        self.con.execute("SET enable_external_access=false")
        self.con.execute(f"SET memory_limit='{MEMORY_LIMIT}'")
        self.con.execute("SET threads=2")
        self.con.execute("SET lock_configuration=true")
        self._districts: list[dict] | None = None
        self._prefixes: list[str] | None = None

    # ---------- engine ----------
    def _ensure(self, names) -> None:
        """Register a view for each named table, fetching its file first when the warehouse is remote."""
        todo = [n for n in names if n in self.tables and n not in self._ready]
        if not todo:
            return
        with self._load_lock:
            for name in todo:
                if name in self._ready:
                    continue
                f = self.remote.fetch(self.tables[name]["file"]) if self.remote else self.dir / self.tables[name]["file"]
                path = str(f).replace("'", "''")
                self.con.execute(f"CREATE VIEW IF NOT EXISTS {name} AS SELECT * FROM read_parquet('{path}')")
                self._ready.add(name)

    def mentioned(self, sql: str) -> list[str]:
        """Warehouse tables named in a statement, in catalogue order."""
        found = set(self._mention.findall(sql)) if self._mention else set()
        return [n for n in self.tables if n in found]

    def _run(self, sql: str, params: list | None = None, max_rows: int = MAX_ROWS_HARD,
             timeout: float = QUERY_TIMEOUT_S, max_bytes: int | None = None) -> dict:
        self._ensure(self.mentioned(sql))  # before the clock starts: a first download is not a slow query
        cur = self.con.cursor()
        timed_out = threading.Event()

        def _stop():
            timed_out.set()
            cur.interrupt()

        timer = threading.Timer(timeout, _stop)
        timer.start()
        try:
            cur.execute(sql, params or [])
            cols = [d[0] for d in cur.description] if cur.description else []
            rows, size, truncated, too_big = [], 0, False, False
            while not (truncated or too_big):
                chunk = cur.fetchmany(min(100, max_rows + 1 - len(rows)))
                if not chunk:
                    break
                for raw in chunk:
                    if len(rows) == max_rows:
                        truncated = True
                        break
                    row = dict(zip(cols, (_json_safe(v) for v in raw)))
                    if max_bytes is not None:
                        size += len(json.dumps(row, ensure_ascii=False).encode("utf-8", "replace"))
                        if size > max_bytes:
                            too_big = True
                            break
                    rows.append(row)
        except duckdb.Error as e:
            if timed_out.is_set():
                raise AtlasError(f"Query stopped after {timeout:.0f} seconds. Narrow it with WHERE or aggregate.") from None
            raise AtlasError(f"DuckDB error: {e}") from None
        finally:
            timer.cancel()
            cur.close()
        out = {"columns": cols, "rows": rows, "row_count": len(rows), "truncated": truncated or too_big}
        if too_big:
            out["too_big"] = True
        return out

    def _citation(self, t: dict) -> str:
        year = (self.generated or str(_dt.date.today()))[:4]
        return (f"Sameen, H. ({year}). {NAME}: {t['name']}. {SITE} — derived from {t.get('source') or 'sources listed in the catalogue'}.")

    def _licence(self, t: dict) -> dict:
        lic = t.get("licence") or {}
        return {"label": lic.get("label"), "reuse": lic.get("reuse"), "note": lic.get("note"),
                "terms": [{"name": x.get("name"), "url": x.get("url"), "summary": x.get("summary")}
                          for x in (lic.get("terms") or [])]}

    # ---------- catalogue ----------
    def list_tables(self, kind: str | None = None, search: str | None = None) -> dict:
        toks = _norm(search or "").split()
        out = []
        for t in self.tables.values():
            if kind and t.get("kind") != kind:
                continue
            hay = _norm(" ".join([t["name"], t.get("description") or "", t.get("source") or "",
                                   " ".join(c["name"] for c in t.get("columns") or [])]))
            if toks and not all(k in hay for k in toks):
                continue
            out.append({"name": t["name"], "kind": t.get("kind"), "rows": t.get("rows"),
                        "span": t.get("span"), "description": t.get("description")})
        return {"warehouse": NAME, "built": self.generated,
                "kinds": [{"key": k["key"], "label": k["label"]} for k in self.catalog.get("kinds", [])],
                "count": len(out), "tables": out}

    def _table(self, name: str) -> dict:
        t = self.tables.get(name)
        if not t:
            close = difflib.get_close_matches(name, list(self.tables), n=5, cutoff=0.5)
            raise AtlasError(f"No table named {name!r}." + (f" Did you mean: {', '.join(close)}?" if close else " Use list_tables."))
        return t

    def describe_table(self, table: str, sample_rows: int = 3) -> dict:
        t = self._table(table)
        n = max(0, min(int(sample_rows), 10))
        sample = self._run(f"SELECT * FROM {t['name']} LIMIT {n}")["rows"] if n else []
        return {"name": t["name"], "kind": t.get("kind"), "rows": t.get("rows"), "span": t.get("span"),
                "description": t.get("description"), "notes": t.get("notes"), "unit": t.get("unit"),
                "source": t.get("source"), "keys": t.get("keys"), "columns": t.get("columns"),
                "provenance": t.get("provenance"), "licence": self._licence(t),
                "citation": self._citation(t), "sample": sample}

    def example_queries(self) -> dict:
        return {"examples": self.catalog.get("examples", [])}

    def query_sql(self, sql: str, max_rows: int = 100) -> dict:
        sql = (sql or "").strip().rstrip(";").strip()
        if not sql:
            raise AtlasError("Empty query.")
        try:
            stmts = self.con.extract_statements(sql)
        except duckdb.Error as e:
            raise AtlasError(f"DuckDB could not parse the query: {e}") from None
        if len(stmts) != 1 or stmts[0].type != duckdb.StatementType.SELECT:
            raise AtlasError("Only a single SELECT (or WITH ... SELECT) statement is allowed.")
        cap = max(1, min(int(max_rows), MAX_ROWS_HARD))
        res = self._run(sql, max_rows=cap, max_bytes=MAX_RESULT_BYTES)
        used = self.mentioned(sql)
        res["sources"] = [{"table": n, "source": self.tables[n].get("source"),
                           "licence": (self.tables[n].get("licence") or {}).get("label")} for n in used]
        if res.pop("too_big", False):
            res["note"] = (f"Stopped at {res['row_count']} rows: the result passed {MAX_RESULT_BYTES // 1000:,} KB. "
                           "Select fewer or shorter columns, or aggregate.")
        elif res["truncated"]:
            res["note"] = f"Showing the first {cap} rows only; aggregate or add LIMIT/WHERE for the rest."
        return res

    # ---------- districts ----------
    def districts(self) -> list[dict]:
        if self._districts is None:
            self._districts = self._run(
                "SELECT DISTINCT district_key, district, province FROM district_indicators "
                "WHERE district_key IS NOT NULL ORDER BY 1", max_rows=MAX_ROWS_HARD)["rows"]
        return self._districts

    def resolve_district(self, name: str) -> dict:
        q = _norm(name)
        q = re.sub(r"\b(district|zila|zilla)\b", "", q).strip()
        ds = self.districts()
        keyed = [(d, {_norm(d["district_key"]), _norm(d["district"])}) for d in ds]
        for test in (lambda ks: q in ks,
                     lambda ks: any(k.startswith(q) for k in ks),
                     lambda ks: any(q in k for k in ks)):
            hits = [d for d, ks in keyed if q and test(ks)]
            if len(hits) == 1:
                return hits[0]
            if len(hits) > 1:
                raise AtlasError(f"{name!r} matches several districts: " +
                                 ", ".join(f"{d['district']} ({d['province']})" for d in hits[:12]) + ". Use one of these names.")
        names = {_norm(d["district"]): d for d in ds}
        close = difflib.get_close_matches(q, list(names), n=5, cutoff=0.72)
        if len(close) == 1 or (close and difflib.SequenceMatcher(None, q, close[0]).ratio() > 0.9):
            return names[close[0]]
        raise AtlasError(f"No district matches {name!r}." +
                         (" Closest: " + ", ".join(names[c]["district"] for c in close) + "." if close else ""))

    def _quality(self, where: str, params: list) -> dict:
        """Sample-size rows, keyed by (district_key, survey prefix). Quality rows are filed under the
        survey's field prefix (dhs_fert, pslm, hies_hq...), not under the indicator's group_key."""
        rows = self._run(
            "SELECT district_key, group_key AS prefix, field, value FROM district_indicators "
            f"WHERE kind = 'quality' AND {where}", params, max_rows=100000)["rows"]
        q: dict = {}
        for r in rows:
            q.setdefault((r["district_key"], r["prefix"]), {})[r["field"]] = r["value"]
        return q

    def _prefix(self, field: str | None) -> str | None:
        """The survey prefix whose n_obs / low_n rows cover this raw field (longest match)."""
        if self._prefixes is None:
            rows = self._run("SELECT DISTINCT group_key AS p FROM district_indicators WHERE kind = 'quality'")["rows"]
            self._prefixes = sorted((r["p"] for r in rows if r["p"]), key=len, reverse=True)
        for p in self._prefixes:
            if field and (field == p or field.startswith(p + "_")):
                return p
        return None

    @staticmethod
    def _flag(qual: dict | None) -> dict:
        if not qual:
            return {}
        n = [v for k, v in qual.items() if k.endswith("n_obs") and v is not None]
        low = [v for k, v in qual.items() if k.endswith("low_n") and v is not None]
        out: dict = {}
        if n:
            out["n_obs"] = int(min(n))
        if low:
            out["low_n"] = bool(max(low))
        return out

    def search_indicators(self, query: str, limit: int = 25) -> dict:
        toks = _norm(query).split()
        if not toks:
            raise AtlasError("Give one or more keywords, e.g. 'female literacy' or 'electricity'.")
        cond = " AND ".join(
            ["lower(concat_ws(' ', label, group_label, dataset, indicator, group_key)) LIKE ?"] * len(toks))
        lim = max(1, min(int(limit), 100))
        res = self._run(
            "SELECT group_key, indicator, any_value(label) AS label, any_value(group_label) AS group_label, "
            "any_value(dataset) AS dataset, list(DISTINCT year ORDER BY year) FILTER (year IS NOT NULL) AS years, "
            "count(DISTINCT district_key) AS districts FROM district_indicators "
            f"WHERE kind = 'indicator' AND {cond} GROUP BY 1, 2 ORDER BY districts DESC, 1, 2",
            [f"%{t}%" for t in toks], max_rows=lim)
        tables = self.list_tables(search=query)["tables"][:8]
        return {"query": query, "district_indicators": res["rows"], "more": res["truncated"],
                "other_tables_matching": [{"name": t["name"], "description": t["description"]} for t in tables],
                "hint": "Pass group_key and indicator to compare_districts, or use them in query_sql on district_indicators. "
                        "Tehsil-level and full census-table measures are in place_indicators (see place_indicator_index)."}

    def district_profile(self, district: str, topic: str | None = None, limit: int = 80) -> dict:
        d = self.resolve_district(district)
        key = d["district_key"]
        t = self.tables["district_indicators"]
        base = {"district": d["district"], "province": d["province"], "district_key": key}
        toks = _norm(topic or "").split()
        if not toks:
            groups = self._run(
                "SELECT group_key, any_value(group_label) AS group_label, any_value(dataset) AS dataset, "
                "count(DISTINCT indicator) AS indicators FROM district_indicators "
                "WHERE kind = 'indicator' AND district_key = ? GROUP BY 1 ORDER BY 3, 1", [key])["rows"]
            return {**base, "groups": groups,
                    "hint": "Call again with topic set to keywords (e.g. 'literacy', 'labour force', 'water') to get values."}
        cond = " AND ".join(
            ["lower(concat_ws(' ', label, group_label, dataset, indicator, group_key)) LIKE ?"] * len(toks))
        lim = max(1, min(int(limit), 300))
        res = self._run(
            "SELECT group_key, group_label, dataset, indicator, label, year, value, value_text, field "
            f"FROM district_indicators WHERE kind = 'indicator' AND district_key = ? AND {cond} "
            "ORDER BY dataset, group_key, indicator, year", [key] + [f"%{x}%" for x in toks], max_rows=lim)
        qual = self._quality("district_key = ?", [key])
        for r in res["rows"]:
            r.update(self._flag(qual.get((key, self._prefix(r.pop("field"))))))
            if r.get("value_text") is None:
                r.pop("value_text", None)
        prov = self._run(
            "SELECT group_key, field, value, value_text FROM district_indicators "
            "WHERE kind = 'provenance' AND district_key = ?", [key])["rows"]
        groups = {r["group_key"] for r in res["rows"]}
        return {**base, "topic": topic, "values": res["rows"], "truncated": res["truncated"],
                "provenance": [p for p in prov if p["group_key"] in groups],
                "reading_notes": t.get("notes"), "source": t.get("source"), "citation": self._citation(t)}

    def compare_districts(self, group_key: str, indicator: str, year: str | None = None,
                          province: str | None = None, order: str = "desc", limit: int = 20) -> dict:
        t = self.tables["district_indicators"]
        where, params = ["kind = 'indicator'", "group_key = ?", "indicator = ?"], [group_key, indicator]
        meta = self._run(
            "SELECT any_value(label) AS label, any_value(group_label) AS group_label, any_value(dataset) AS dataset, "
            "list(DISTINCT year ORDER BY year) FILTER (year IS NOT NULL) AS years, any_value(field) AS field "
            "FROM district_indicators WHERE kind = 'indicator' AND group_key = ? AND indicator = ?", params)["rows"][0]
        prefix = self._prefix(meta.pop("field"))
        if meta["label"] is None and meta["dataset"] is None and not meta["years"]:
            n = self._run("SELECT count(*) AS n FROM district_indicators WHERE kind='indicator' AND group_key = ? AND indicator = ?", params)["rows"][0]["n"]
            if not n:
                raise AtlasError(f"No indicator {indicator!r} in group {group_key!r}. Use search_indicators to find the keys.")
        years = meta.get("years") or []
        if years:
            if year is None:  # latest census year, not the change-between-censuses rows
                plain = [y for y in years if re.fullmatch(r"\d{4}", y)]
                year = (plain or years)[-1]
            elif str(year) not in years:
                raise AtlasError(f"Year {year!r} not available for this indicator; available: {', '.join(years)}.")
            where.append("year = ?")
            params.append(str(year))
        if province:
            where.append("lower(province) LIKE ?")
            params.append(f"%{province.lower().strip()}%")
        direction = "ASC" if str(order).lower().startswith("a") else "DESC"
        w = " AND ".join(where)
        stats = self._run(
            f"SELECT count(value) AS districts, min(value) AS min, median(value) AS median, avg(value) AS unweighted_mean, "
            f"max(value) AS max FROM district_indicators WHERE {w}", params)["rows"][0]
        lim = max(1, min(int(limit), 200))
        res = self._run(
            f"SELECT district_key, district, province, value FROM district_indicators WHERE {w} AND value IS NOT NULL "
            f"ORDER BY value {direction}, district", params, max_rows=lim)
        qual = self._quality("group_key = ?", [prefix]) if prefix else {}
        flagged = 0
        for r in res["rows"]:
            f = self._flag(qual.get((r.pop("district_key"), prefix)))
            r.update(f)
            flagged += bool(f.get("low_n"))
        out = {"indicator": indicator, "group_key": group_key, **meta, "year": year, "province_filter": province,
               "order": direction.lower(), "summary": stats, "rows": res["rows"], "truncated": res["truncated"],
               "note": "unweighted_mean is the simple average across districts, not a national or provincial figure.",
               "source": t.get("source"), "citation": self._citation(t)}
        if flagged:
            out["warning"] = f"{flagged} of the listed districts have low_n = true (sample under 30): treat their values and ranks as unreliable."
        return out


# ---------------------------------------------------------------- MCP wiring
# One small PNG: Claude ignores inline SVGs, and drops a server's whole description when it passes about 16,000
# characters. https://claude.com/docs/connectors/building/mcp-apps/design-guidelines#declare-an-app-icon-for-claude
ICON_FILES = [("icon-128.png", "image/png", ["128x128"])]


def icon_folder(folder: str | os.PathLike | None = None) -> Path:
    return Path(folder or os.environ.get("ATLAS_ICONS") or Path(__file__).resolve().parent.parent / "app" / "assets" / "img")


def load_icons(folder: str | os.PathLike | None = None) -> list:
    """The site's own mark as a data: URI, so the connector carries the same mark as the site
    and needs no network. Folder: $ATLAS_ICONS, else ../app/assets/img. Returns [] if none are found."""
    try:
        from mcp.types import Icon
    except ImportError:  # older SDKs have no icons
        return []
    d = icon_folder(folder)
    icons = []
    for name, mime, sizes in ICON_FILES:
        f = d / name
        if f.is_file():
            uri = f"data:{mime};base64," + base64.b64encode(f.read_bytes()).decode("ascii")
            try:
                icons.append(Icon(src=uri, mime_type=mime, sizes=sizes))
            except Exception:  # SDKs that spell the field mimeType
                icons.append(Icon(src=uri, mimeType=mime, sizes=sizes))
    return icons


def build_server(atlas: Atlas, host: str = "127.0.0.1", port: int = 8000, gate=None):
    """gate: optional context-manager factory entered around every tool call (hosted.py limits concurrency with it)."""
    try:  # mcp >= 2
        from mcp.server.mcpserver import MCPServer as Server
        server = Server(NAME, instructions=INSTRUCTIONS, website_url=SITE, icons=load_icons() or None)
    except ImportError:  # mcp 1.x
        from mcp.server.fastmcp import FastMCP as Server
        server = Server(NAME, instructions=INSTRUCTIONS, host=host, port=port)
    from mcp.types import ToolAnnotations

    def tool(title):  # Claude's directory reads the title from the annotations; other clients read it from the tool
        ro = ToolAnnotations(title=title, readOnlyHint=True, destructiveHint=False, openWorldHint=False)
        return server.tool(title=title, annotations=ro)

    def guard(fn, *a, **k):
        try:
            with gate() if gate else contextlib.nullcontext():
                return fn(*a, **k)
        except AtlasError as e:
            return {"error": str(e)}

    @tool("List tables")
    def list_tables(kind: str | None = None, search: str | None = None) -> dict:
        """List the warehouse tables with a one-line description each.
        kind filters by section: geography, census, places, economy, state, reference.
        search filters by keywords found in the table name, description, source or column names."""
        return guard(atlas.list_tables, kind, search)

    @tool("Describe a table")
    def describe_table(table: str, sample_rows: int = 3) -> dict:
        """Full documentation for one table: columns, units, source, join keys, licence, a citation, sample rows,
        and `notes`, which record double-counting traps, suppression and unit quirks that affect totals."""
        return guard(atlas.describe_table, table, sample_rows)

    @tool("Search district indicators")
    def search_indicators(query: str, limit: int = 25) -> dict:
        """Find district-level indicators by keyword (all keywords must match), e.g. 'female literacy', 'unemployment',
        'piped water'. Returns group_key and indicator keys for compare_districts, plus other tables that match."""
        return guard(atlas.search_indicators, query, limit)

    @tool("District profile")
    def district_profile(district: str, topic: str | None = None, limit: int = 80) -> dict:
        """Indicators for one district. Without topic, lists the indicator groups available for it.
        With topic keywords (e.g. 'literacy', 'labour force', 'housing'), returns the values with their year,
        source dataset, sample size (n_obs) and small-sample flag (low_n)."""
        return guard(atlas.district_profile, district, topic, limit)

    @tool("Compare districts")
    def compare_districts(group_key: str, indicator: str, year: str | None = None, province: str | None = None,
                          order: str = "desc", limit: int = 20) -> dict:
        """Rank districts on one indicator (keys from search_indicators). year defaults to the latest available;
        province narrows to one province or territory; order is 'desc' or 'asc'. Rows carry n_obs and low_n where
        the source is a survey."""
        return guard(atlas.compare_districts, group_key, indicator, year, province, order, limit)

    @tool("Run SQL")
    def query_sql(sql: str, max_rows: int = 100) -> dict:
        """Run one read-only DuckDB SELECT over the warehouse tables (names from list_tables, columns and
        caveats from describe_table). max_rows defaults to 100, at most 1000; queries stop after 20 seconds.
        The column `group` is named group_key. For a map, join district_boundaries and select its svg_path."""
        return guard(atlas.query_sql, sql, max_rows)

    @tool("Example queries")
    def example_queries() -> dict:
        """Worked SQL examples from the site's query console, useful as patterns for query_sql."""
        return guard(atlas.example_queries)

    return server


def default_warehouse() -> Path:
    """$ATLAS_WAREHOUSE, else ../warehouse (the packed desktop extension), else ../app/data/warehouse (the repo)."""
    if os.environ.get("ATLAS_WAREHOUSE"):
        return Path(os.environ["ATLAS_WAREHOUSE"])
    root = Path(__file__).resolve().parent.parent
    bundled = root / "warehouse"
    return bundled if (bundled / "catalog.json").exists() else root / "app" / "data" / "warehouse"


def main() -> None:
    ap = argparse.ArgumentParser(description=f"{NAME} MCP server")
    ap.add_argument("--warehouse", default=None, help="folder holding catalog.json and the Parquet files")
    ap.add_argument("--http", action="store_true", help="serve streamable HTTP instead of stdio")
    ap.add_argument("--host", default=os.environ.get("ATLAS_HOST", "127.0.0.1"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8000")))
    a = ap.parse_args()
    where = Path(a.warehouse) if a.warehouse else default_warehouse()
    # No warehouse on disk (the script is running on its own): read the site's public copy.
    atlas = Atlas(where if a.warehouse or (where / "catalog.json").exists() else RemoteWarehouse())
    server = build_server(atlas, a.host, a.port)
    if not a.http:
        server.run("stdio")
        return
    try:
        server.run("streamable-http", host=a.host, port=a.port, stateless_http=True, json_response=True)
    except TypeError:  # mcp 1.x takes host/port in the constructor
        server.run("streamable-http")


if __name__ == "__main__":
    main()
