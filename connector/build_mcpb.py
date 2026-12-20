#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = ["mcp>=1.2", "duckdb>=1.2"]
# ///
"""Pack the connector as a Claude Desktop extension (.mcpb).

    uv run connector/build_mcpb.py            # -> connector/dist/pakistan-data-atlas-<version>.mcpb

The bundle holds the server, the whole warehouse (catalog.json + Parquet) and the icon, so it
works on any machine with no repo. Rerun after etl/build_web_warehouse.py; bump VERSION when
the tools change. Layout follows the MCPB "uv" server type: Claude Desktop runs the server with
uv, which fetches Python and the two dependencies on first start.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
sys.path.insert(0, str(HERE))
import atlas_mcp as m  # noqa: E402

VERSION = "0.1.0"
SLUG = "pakistan-data-atlas"
DEPENDENCIES = ["mcp>=1.2", "duckdb>=1.2"]
DESCRIPTION = "Pakistan's district, census and economic statistics, with sources and caveats, as read-only tools."


def manifest(atlas: m.Atlas, tools: list[dict]) -> dict:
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
            "size and a small-sample flag. All data is inside the extension: nothing is sent anywhere, and no "
            f"account is needed. Data as built on {atlas.generated}."),
        "author": {"name": "Adaad", "url": "https://adaad.org"},
        "homepage": m.SITE,
        "documentation": "https://github.com/hibasameen/datadarbar/tree/main/connector",
        "repository": {"type": "git", "url": "https://github.com/hibasameen/datadarbar"},
        "icon": "icon.png",
        "server": {
            "type": "uv",
            "entry_point": "server/atlas_mcp.py",
            "mcp_config": {"command": "uv", "args": ["run", "--directory", "${__dirname}", "server/atlas_mcp.py"]},
        },
        "tools": tools,
        "keywords": ["pakistan", "statistics", "census", "districts", "open data", "economics"],
        "license": "MIT",
        "compatibility": {"platforms": ["darwin", "win32", "linux"], "runtimes": {"python": ">=3.10"}},
    }


def pyproject() -> str:
    deps = "".join(f'    "{d}",\n' for d in DEPENDENCIES)
    return (f'[project]\nname = "{SLUG}"\nversion = "{VERSION}"\ndescription = "{DESCRIPTION}"\n'
            f'requires-python = ">=3.10"\ndependencies = [\n{deps}]\n')


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--warehouse", default=str(REPO / "app" / "data" / "warehouse"))
    ap.add_argument("--out", default=None, help="output file (default connector/dist/<slug>-<version>.mcpb)")
    a = ap.parse_args()

    wh = Path(a.warehouse)
    atlas = m.Atlas(wh)
    listed = asyncio.run(m.build_server(atlas).list_tools())
    tools = [{"name": t.name, "description": " ".join((t.description or "").split())} for t in listed]

    icon = HERE / "icon.png"
    if not icon.exists():
        sys.exit("connector/icon.png is missing (512x512 PNG of the favicon).")

    files: list[tuple[str, bytes | Path]] = [
        ("manifest.json", (json.dumps(manifest(atlas, tools), indent=2, ensure_ascii=False) + "\n").encode()),
        ("pyproject.toml", pyproject().encode()),
        ("icon.png", icon),
        ("server/atlas_mcp.py", HERE / "atlas_mcp.py"),
        ("LICENSE", REPO / "LICENSE"),
        ("warehouse/catalog.json", wh / "catalog.json"),
    ]
    files += [(f"warehouse/{t['file']}", wh / t["file"]) for t in atlas.tables.values()]

    out = Path(a.out) if a.out else HERE / "dist" / f"{SLUG}-{VERSION}.mcpb"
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
    print(f"{out}  ({out.stat().st_size / 1e6:.1f} MB, {len(atlas.tables)} tables, {len(tools)} tools, data built {atlas.generated})")


if __name__ == "__main__":
    main()
