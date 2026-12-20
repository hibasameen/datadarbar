# Pakistan Data Atlas connector (MCP)

A read-only [Model Context Protocol](https://modelcontextprotocol.io) server over the
site's public warehouse. It lets Claude, Codex or any MCP client look up district
figures and run SQL against the same Parquet files and `catalog.json` that
`/query.html` uses. There is no separate copy of the data and no model on our side:
the user's own assistant does the reasoning.

Status: local build, not yet hosted.

## Tools

| Tool | What it does |
|---|---|
| `list_tables` | Tables by section or keyword |
| `describe_table` | Columns, units, source, licence, citation, sample rows and the catalogue's caveats |
| `search_indicators` | Find district indicators by keyword |
| `district_profile` | One district's values, with sample size and small-sample flag |
| `compare_districts` | Rank districts on one indicator |
| `query_sql` | One DuckDB `SELECT`, capped at 1,000 rows and 20 seconds |
| `example_queries` | The console's worked examples |

Everything a tool says about a table is read from `catalog.json`, so rebuilding the
warehouse (`etl/build_web_warehouse.py`) updates the connector too.

## Run it

Needs [uv](https://docs.astral.sh/uv/); dependencies are declared in the script.

```bash
uv run connector/atlas_mcp.py            # stdio, for desktop clients
uv run connector/atlas_mcp.py --http     # http://127.0.0.1:8000/mcp
```

The warehouse folder comes from `--warehouse`, then `$ATLAS_WAREHOUSE`, then
`app/data/warehouse` in this repo.

The server's icon is the site favicon, read from `app/assets/img` (or `$ATLAS_ICONS`)
and sent inline, so changing the favicon changes the connector's icon too.

### Claude Code

```bash
claude mcp add pakistan-data-atlas -- uv run /ABSOLUTE/PATH/TO/connector/atlas_mcp.py
```

### Claude Desktop

Add to `claude_desktop_config.json` (Settings, Developer, Edit Config):

```json
{
  "mcpServers": {
    "pakistan-data-atlas": {
      "command": "uv",
      "args": ["run", "/ABSOLUTE/PATH/TO/connector/atlas_mcp.py"]
    }
  }
}
```

### Codex

```bash
codex mcp add pakistan-data-atlas -- uv run /ABSOLUTE/PATH/TO/connector/atlas_mcp.py
```

Or add to `~/.codex/config.toml` (shared by the Codex CLI and IDE extension):

```toml
[mcp_servers.pakistan-data-atlas]
command = "uv"
args = ["run", "/ABSOLUTE/PATH/TO/connector/atlas_mcp.py"]
```

If a client cannot find `uv`, give its full path (`which uv`).

## Desktop extension (.mcpb)

For a double-click install in the Claude desktop app, with the Atlas icon:

```bash
uv run connector/build_mcpb.py     # -> connector/dist/pakistan-data-atlas-<version>.mcpb
```

The bundle contains the server, the whole warehouse and `icon.png`, so it works without
this repo. It uses MCPB's `uv` server type (manifest 0.4, still marked experimental in
the MCPB spec): the app runs the server with uv, which fetches Python (3.11+) and the
dependencies on first start, at the exact versions and hashes in the bundled `uv.lock`.
The lock is made at build time, so each bundle pins what was current when it was built;
rebuilding picks up newer releases. The bundled `LICENSE` is the MIT licence for the code
followed by every table's own terms, generated from `catalog.json`. Rerun the build after `etl/build_web_warehouse.py`, and bump
`VERSION` in `build_mcpb.py` when the tools change. `connector/dist/` is not committed.

Check a build with `npx @anthropic-ai/mcpb validate manifest.json` on the unpacked bundle.

## Safety

- Only a single `SELECT` statement is accepted (checked with DuckDB's own parser).
- DuckDB runs in memory with external access off and the configuration locked: it can
  read the warehouse folder and nothing else, on disk or over the network.
- Queries are stopped after 20 seconds; memory is capped (`$ATLAS_MEMORY_LIMIT`, 512MB).

## Tests

```bash
uv run --with pytest --with mcp --with duckdb pytest connector/
```

## Hosting later

`--http --host 0.0.0.0` with `$PORT` set is what a container host (for example Google
Cloud Run) needs; the image only has to contain this file and `app/data/warehouse`.
Before exposing it publicly, add rate limiting and a spending alert on the host.
