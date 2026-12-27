# Pakistan Data Atlas connector (MCP)

A read-only [Model Context Protocol](https://modelcontextprotocol.io) server over the
site's public warehouse. It lets Claude, ChatGPT, Codex or any MCP client look up district
figures and run SQL against the same Parquet files and `catalog.json` that
`/query.html` uses. There is no model on our side: the user's own assistant does the reasoning.

Live at `https://mcp.adaad.org/mcp` (Fly.io, since 2026-12-25), serving its own copy of the
warehouse. It redeploys itself after every data release: see [On Fly.io](#on-flyio).

## Install

The public steps are on the site at `connect.html`. In Claude, add a custom connector with the address above. Or:

```bash
claude mcp add --transport http pakistan-data-atlas https://mcp.adaad.org/mcp
codex mcp add pakistan-data-atlas --url https://mcp.adaad.org/mcp
```

## Run it on your own computer, without this repo

```bash
codex mcp add pakistan-data-atlas -- uv run https://raw.githubusercontent.com/hibasameen/datadarbar/main/connector/atlas_mcp.py
claude mcp add pakistan-data-atlas -- uv run https://raw.githubusercontent.com/hibasameen/datadarbar/main/connector/atlas_mcp.py
```

Claude desktop app: download `app/downloads/pakistan-data-atlas.mcpb` from the site and double-click it.

Run on its own like this, the server has no warehouse on disk, so it reads the site's public one:
`catalog.json` at start, then each Parquet table the first time a question needs it, cached in
`~/.cache/pakistan-data-atlas` (`$ATLAS_CACHE`). A new release on the site is picked up at the next
start. `$ATLAS_URL` points it at another copy of the warehouse.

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

### Maps

`district_boundaries` holds the shape of all 156 districts, so an assistant can draw a map without a boundary file.
`svg_path` is under 20,000 characters for the whole country, small enough to pass through a conversation; `geojson`
is the full geometry. Rebuild it when `app/data/districts_2023_geo.js` changes:

```bash
python3 etl/geography/build_district_boundaries.py   # needs shapely 2.1 or later
python3 etl/catalog_merge.py district_boundaries
```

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

The server's icon is `app/assets/img/icon-128.png` (or the same file in `$ATLAS_ICONS`), sent inline. Keep it a
single PNG under 10 KB: Claude ignores inline SVGs and drops oversized icons. When the logo changes, remake it and
`favicon.ico` from `connector/icon.png`.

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

`uv run connector/build_mcpb.py --online` builds the small version the site offers
(`app/downloads/pakistan-data-atlas.mcpb`, under 100 KB): no data inside, tables fetched on demand.
Rebuild and commit it when `atlas_mcp.py` or the tools change; a data release needs no rebuild.

Check a build with `npx @anthropic-ai/mcpb validate manifest.json` on the unpacked bundle.

## Safety

- Only a single `SELECT` statement is accepted (checked with DuckDB's own parser).
- DuckDB runs in memory with external access off and the configuration locked: it can
  read the warehouse folder and nothing else, on disk or over the network.
- Queries are stopped after 20 seconds; memory is capped (`$ATLAS_MEMORY_LIMIT`, 512MB).

## Tests

```bash
uv run --with pytest --with mcp --with duckdb --with uvicorn pytest connector/
```

## Hosted version

`hosted.py` serves the same tools at a public address, so people paste a link instead of installing anything:

```bash
uv run connector/hosted.py                                        # http://127.0.0.1:8080/mcp
claude mcp add --transport http pakistan-data-atlas http://127.0.0.1:8080/mcp
docker build -f connector/Dockerfile -t atlas-connector .         # from the repo root
```

The image carries its own copy of `app/data/warehouse`, so it puts no load on the site
and has to be redeployed with each data release. It fits a 512 MB instance (about 130 MB idle, under
400 MB in normal use).

| Limit | Default | Setting |
|---|---|---|
| Requests per client address | 120 a minute | `ATLAS_CLIENT_PER_MIN` |
| Requests in all | 600 a minute | `ATLAS_TOTAL_PER_MIN` |
| Data sent | 1,000 MB a day | `ATLAS_MB_PER_DAY` |
| Queries at once | 2 | `ATLAS_MAX_QUERIES` |
| Query memory | 200 MB | `ATLAS_MEMORY_LIMIT` |

- Claude's web, desktop and phone apps call from Anthropic's shared addresses, so those count towards the overall
  limits only (`ATLAS_SHARED_NETS`).
- It listens at one address with no sign-in, so it must stay read-only and hold only public data.
- A browser that opens the address is sent to `ATLAS_HELP_URL` (set in `fly.toml`).
- `ATLAS_PROXY_HOPS` is how many proxies the host puts in front (1 in the image). Check it after deploying: set too
  low or high, visitors may share one limit or be able to dodge theirs.
- Counters live in memory, so run one instance; they reset on restart.
- Known gap: a query written to build one enormous text value can use more memory than the limit and make the host
  restart the server. It holds no state, so it comes back as it was, but calls in progress are lost.
- `requirements.txt` pins every package by hash. Refresh it with
  `uv pip compile --universal --python-version 3.12 --generate-hashes`.

### On Fly.io

`fly.toml` asks for one always-on 512 MB machine in the US East region ($3.69 a month in December 2026, inside the
$5 of monthly usage on Fly's Free plan). Once, on your own computer:

```bash
brew install flyctl
fly auth signup                          # or: fly auth login
fly apps create pakistan-data-atlas      # if the name is taken, pick another and change `app` in fly.toml
```

After that it deploys itself. `.github/workflows/connector.yml` runs when a merge to `main` changes
`app/data/warehouse` or `connector`: it runs the tests, deploys, then checks that the live server carries the new
release. It needs a Fly token, limited to this app, in the repository secret `FLY_API_TOKEN`:

```bash
fly tokens create deploy -a pakistan-data-atlas -x 8760h    # good for a year; make a new one before it runs out
```

Paste the whole of what it prints into GitHub: Settings, Secrets and variables, Actions, New repository secret.
To deploy without a data change, use Run workflow on the repository's Actions page. By hand, from an up-to-date `main`:

```bash
connector/deploy_fly.sh --check          # gathers and checks the files, sends nothing
connector/deploy_fly.sh                  # deploys
python3 connector/check_hosted.py https://mcp.adaad.org --expect app/data/warehouse/catalog.json
```

The last line of the check matters most after a first deploy: it fails if `ATLAS_PROXY_HOPS` is wrong for the host.
`mcp.adaad.org` is a CNAME at Squarespace to `8lxd33n.pakistan-data-atlas.fly.dev`, and Fly renews its certificate.
Give people only that address: it can move to another host, while `pakistan-data-atlas.fly.dev` (which also works) cannot.
Fly has no spending cap, only alert emails; set one on its billing page. `fly scale count 0` switches the connector off.

### Usage totals

The hosted server counts, per UTC day, how often each assistant connected (by the name it gives for itself), how
often each tool was called, and how many requests a limit turned away. It keeps counts only, in memory, and shows
them at `https://mcp.adaad.org/stats`. `.github/workflows/connector-stats.yml` saves them every three hours to the
`connector-stats` branch (`daily.csv`, `runs.csv`), because a restart clears them.

A connection is a session, not a person or an install: an assistant connects when it is added and again in later
chats, and Claude's and ChatGPT's users all arrive from their providers' servers. Read it alongside the
`connect-<assistant>-open` and `connect-<assistant>-copy` click events from the site's connect page.
