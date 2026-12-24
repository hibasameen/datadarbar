#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["mcp>=1.2", "duckdb>=1.2"]
# ///
"""Pack the connector as a Claude Desktop extension (.mcpb).

    uv run connector/build_mcpb.py            # -> connector/dist/pakistan-data-atlas-<version>.mcpb

The bundle holds the server, the whole warehouse (catalog.json + Parquet) and the icon, so it
works on any machine with no repo. Rerun after etl/build_web_warehouse.py; bump VERSION when
the tools change. Layout follows the MCPB "uv" server type: Claude Desktop runs the server with
uv, which fetches Python and the dependencies on first start, at the exact versions (and hashes)
in the bundled uv.lock. The lock is made fresh at build time, so each bundle pins what was
current when it was built; the server is started with `python`, not as a script, because uv
ignores the project (and its lock) for a script that carries its own dependency header.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
sys.path.insert(0, str(HERE))
import atlas_mcp as m  # noqa: E402

VERSION = "0.1.0"
SLUG = "pakistan-data-atlas"
DEPENDENCIES = ["mcp>=1.2", "duckdb>=1.2"]
# Current mcp and duckdb releases need 3.11+; allowing 3.10 would make uv lock two versions of each.
PYTHON = ">=3.11"
DESCRIPTION = "Pakistan's district, census and economic statistics, with sources and caveats, as read-only tools."


def manifest(atlas: m.Atlas, tools: list[dict], online: bool = False) -> dict:
    n = len(atlas.tables)
    return {
        "manifest_version": "0.4",
        "name": SLUG,
        "display_name": m.NAME,
        "version": VERSION,
        "description": DESCRIPTION,
        "long_description": (
            f"{m.NAME} ({m.SITE}) is an open warehouse of Pakistan statistics: {n} tables covering district and "
            "tehsil indicators from the population census and household surveys, plus trade, the federal budget, "
            "national accounts, energy, climate, schools, health, crime and the courts.\n\n"
            "This extension lets Claude look up a district, rank districts on an indicator, and run read-only SQL "
            "over the tables. Every answer carries the original source, and survey estimates carry their sample "
            "size and a small-sample flag. "
            + (f"Tables are downloaded from {m.SITE} the first time a question needs them and kept on this "
               "computer, so the data follows the site's latest release; your questions are not sent to the site, "
               "and no account is needed.\n\n" if online else
               "All data is inside the extension: nothing is sent anywhere, and no "
               f"account is needed. Data as built on {atlas.generated}.\n\n") +
            f"Licences: the code is MIT; each table keeps its source's terms ({reuse_summary(atlas)}). "
            "Non-commercial tables (for example State Bank of Pakistan, Meta's Relative Wealth Index) may not be "
            "reused commercially. Every table's terms are in the bundled LICENSE and in describe_table."),
        "author": {"name": "Adaad", "url": "https://adaad.org"},
        "homepage": m.SITE,
        "documentation": "https://github.com/hibasameen/datadarbar/tree/main/connector",
        "repository": {"type": "git", "url": "https://github.com/hibasameen/datadarbar"},
        "icon": "icon.png",
        "server": {
            "type": "uv",
            "entry_point": "server/atlas_mcp.py",
            "mcp_config": {"command": "uv", "args": ["run", "--directory", "${__dirname}", "--frozen", "--no-config",
                                                     "python", "server/atlas_mcp.py"]},
        },
        "tools": tools,
        "keywords": ["pakistan", "statistics", "census", "districts", "open data", "economics"],
        "license": "MIT (code); data under each table's own terms, listed in LICENSE",
        "compatibility": {"platforms": ["darwin", "win32", "linux"], "runtimes": {"python": PYTHON}},
    }


def pyproject(deps: list[str]) -> str:
    lines = "".join(f'    "{d}",\n' for d in deps)
    return (f'[project]\nname = "{SLUG}"\nversion = "{VERSION}"\ndescription = "{DESCRIPTION}"\n'
            f'requires-python = "{PYTHON}"\ndependencies = [\n{lines}]\n\n[tool.uv]\npackage = false\n')


def locked_project() -> tuple[str, str, dict[str, str]]:
    """pyproject.toml with the direct dependencies pinned (==), and a uv.lock pinning every package
    with hashes. Resolved now, against PyPI; returns (pyproject, lock, {name: version})."""
    uv = os.environ.get("UV") or shutil.which("uv")
    if not uv:
        sys.exit("uv is needed to lock the bundle's dependencies.")
    names = [re.split(r"[<>=!~ ]", dep, maxsplit=1)[0] for dep in DEPENDENCIES]
    with tempfile.TemporaryDirectory() as d:
        proj, lock = Path(d) / "pyproject.toml", Path(d) / "uv.lock"

        def relock(deps: list[str]) -> dict:
            proj.write_text(pyproject(deps))
            r = subprocess.run([uv, "lock", "--no-config", "--directory", d], capture_output=True, text=True)
            if r.returncode:
                sys.exit(f"uv lock failed:\n{r.stderr}")
            versions: dict[str, set] = {}
            for p in tomllib.loads(lock.read_text())["package"]:
                versions.setdefault(p["name"], set()).add(p["version"])
            split = {n: sorted(v) for n, v in versions.items() if n in names and len(v) > 1}
            if split:
                sys.exit(f"uv locked more than one version of {split}; raise PYTHON in build_mcpb.py.")
            return {n: v.pop() for n, v in versions.items()}

        resolved = relock(DEPENDENCIES)
        pins = {n: resolved[n] for n in names}
        relock([f"{n}=={v}" for n, v in pins.items()])
        return proj.read_text(), lock.read_text(), pins


REUSE_ORDER = [("non-commercial", "Non-commercial: not for commercial reuse"),
               ("share-alike", "Share-alike: derived works must carry the same licence"),
               ("unstated", "No licence stated by the source: ask the source before reuse"),
               ("open", "Open")]


def reuse_summary(atlas: m.Atlas) -> str:
    count = {}
    for t in atlas.tables.values():
        r = (t.get("licence") or {}).get("reuse") or "unstated"
        count[r] = count.get(r, 0) + 1
    return ", ".join(f"{count[r]} {r}" for r, _ in REUSE_ORDER if count.get(r))


def licence_text(atlas: m.Atlas) -> str:
    """The repo's MIT licence for the code, then every bundled table's own terms, from catalog.json."""
    out = [(REPO / "LICENSE").read_text(encoding="utf-8").rstrip(), "", "=" * 72,
           "DATA", "=" * 72, "",
           "The MIT licence above covers the code only. The tables in warehouse/ keep their sources'",
           f"terms ({reuse_summary(atlas)}). Cite the source named in each table and",
           f"{m.NAME} ({m.SITE}) as the compiler.", ""]
    groups: dict[str, list] = {}
    for name in sorted(atlas.tables):
        lic = atlas.tables[name].get("licence") or {}
        groups.setdefault(lic.get("reuse") or "unstated", []).append((name, lic))
    known = [r for r, _ in REUSE_ORDER]
    for r, heading in REUSE_ORDER + [(r, r) for r in groups if r not in known]:
        if r not in groups:
            continue
        out += [f"{heading} ({len(groups[r])} tables)", "-" * 40]
        for name, lic in groups[r]:
            terms = "; ".join(f"{x.get('name')}" + (f" <{x['url']}>" if x.get("url") else "")
                              for x in lic.get("terms") or []) or "none stated"
            out.append(f"  {name}: {terms}")
            if lic.get("note"):
                out.append(f"      {lic['note']}")
        out.append("")
    return "\n".join(out)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--warehouse", default=str(REPO / "app" / "data" / "warehouse"))
    ap.add_argument("--out", default=None, help="output file (default connector/dist/<slug>-<version>.mcpb)")
    ap.add_argument("--online", action="store_true",
                    help="leave the data out: the server fetches tables from the site on demand. A few hundred KB, "
                         "never stale, and small enough to publish from the site (default app/downloads/<slug>.mcpb)")
    a = ap.parse_args()

    wh = Path(a.warehouse)
    atlas = m.Atlas(wh)
    listed = asyncio.run(m.build_server(atlas).list_tools())
    tools = [{"name": t.name, "description": " ".join((t.description or "").split())} for t in listed]

    icon = HERE / "icon.png"
    if not icon.exists():
        sys.exit("connector/icon.png is missing (512x512 PNG of the favicon).")

    proj_text, lock_text, pins = locked_project()
    files: list[tuple[str, bytes | Path]] = [
        ("manifest.json", (json.dumps(manifest(atlas, tools, a.online), indent=2, ensure_ascii=False) + "\n").encode()),
        ("pyproject.toml", proj_text.encode()),
        ("uv.lock", lock_text.encode()),
        ("icon.png", icon),
        ("server/atlas_mcp.py", HERE / "atlas_mcp.py"),
        ("LICENSE", licence_text(atlas).encode()),
    ]
    if not a.online:
        files += [("warehouse/catalog.json", wh / "catalog.json")]
        files += [(f"warehouse/{t['file']}", wh / t["file"]) for t in atlas.tables.values()]

    default = REPO / "app" / "downloads" / f"{SLUG}.mcpb" if a.online else HERE / "dist" / f"{SLUG}-{VERSION}.mcpb"
    out = Path(a.out) if a.out else default
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
        for arc, src in files:
            if isinstance(src, Path):
                # Parquet is already compressed; storing it keeps the build fast.
                z.write(src, arc, compress_type=zipfile.ZIP_STORED if arc.endswith(".parquet") else None)
            else:
                z.writestr(arc, src)
    tmp.replace(out)
    data = "data fetched from the site on demand" if a.online else f"data built {atlas.generated}"
    print(f"{out}  ({out.stat().st_size / 1e6:.2f} MB, {len(atlas.tables)} tables, {len(tools)} tools, {data})")
    print("pinned: " + ", ".join(f"{n}=={v}" for n, v in pins.items()) + f"; uv.lock holds {lock_text.count('[[package]]')} packages")


if __name__ == "__main__":
    main()
