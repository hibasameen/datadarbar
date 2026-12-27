"""Tests for the Pakistan Data Atlas MCP server.  Run: uv run --with pytest --with mcp --with duckdb pytest connector/"""
import asyncio
import json
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import atlas_mcp as m  # noqa: E402


@pytest.fixture(scope="module")
def atlas():
    return m.Atlas(m.default_warehouse())


def test_every_catalogued_table_is_queryable(atlas):
    assert len(atlas.tables) == len(atlas.catalog["tables"])
    for name in atlas.tables:
        assert atlas.query_sql(f"SELECT * FROM {name} LIMIT 1")["columns"]


def test_catalogue_examples_run(atlas):
    for ex in atlas.example_queries()["examples"]:
        atlas.query_sql(ex["sql"])


@pytest.mark.parametrize("sql", [
    "DROP VIEW mpi_districts",
    "SELECT 1; SELECT 2",
    "COPY mpi_districts TO '/tmp/x.csv'",
    "SET memory_limit='10GB'",
    "CREATE TABLE t AS SELECT 1",
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM read_parquet('https://atlas.adaad.org/x.parquet')",
    "INSTALL httpfs",
    "ATTACH '/tmp/x.db'",
])
def test_only_reads_of_the_warehouse_are_allowed(atlas, sql):
    with pytest.raises(m.AtlasError):
        atlas.query_sql(sql)


def test_row_cap(atlas):
    r = atlas.query_sql("SELECT * FROM district_indicators", max_rows=5)
    assert r["row_count"] == 5 and r["truncated"] and r["sources"][0]["table"] == "district_indicators"
    assert atlas.query_sql("SELECT * FROM district_indicators", max_rows=10**6)["row_count"] == m.MAX_ROWS_HARD


def test_district_resolution(atlas):
    assert atlas.resolve_district("Attock District")["district_key"] == "attock"
    assert atlas.resolve_district("lahor")["district"] == "Lahore"
    with pytest.raises(m.AtlasError, match="several"):
        atlas.resolve_district("Karachi")
    with pytest.raises(m.AtlasError):
        atlas.resolve_district("xyzzy")


def test_profile_carries_sample_size_flags(atlas):
    p = atlas.district_profile("Attock", "fertility")
    assert p["values"] and all("n_obs" in v and "low_n" in v for v in p["values"])
    direct = atlas.query_sql("SELECT value FROM district_indicators WHERE district_key='attock' AND field='dhs_fert_n_obs'")
    assert p["values"][0]["n_obs"] == int(direct["rows"][0]["value"])
    assert "groups" in atlas.district_profile("Attock")


def test_compare_matches_sql_and_defaults_to_latest_census(atlas):
    c = atlas.compare_districts("literacy", "literacy_ratio_female", limit=3)
    assert c["year"] == "2023"
    sql = atlas.query_sql("SELECT district, value FROM district_indicators WHERE kind='indicator' AND group_key='literacy' "
                          "AND indicator='literacy_ratio_female' AND year='2023' AND value IS NOT NULL ORDER BY value DESC, district LIMIT 3")
    assert [(r["district"], r["value"]) for r in c["rows"]] == [(r["district"], r["value"]) for r in sql["rows"]]
    with pytest.raises(m.AtlasError):
        atlas.compare_districts("literacy", "no_such_indicator")


def test_survey_ranking_flags_small_samples(atlas):
    s = atlas.search_indicators("stunting")["district_indicators"]
    dhs = next(x for x in s if x["group_key"] == "dhsNutrition")
    c = atlas.compare_districts(dhs["group_key"], dhs["indicator"], limit=200)
    assert all("low_n" in r for r in c["rows"])
    n_low = atlas.query_sql("SELECT count(*) AS n FROM district_indicators WHERE field='dhs_nut_low_n' AND value=1")["rows"][0]["n"]
    with_value = sum(r["low_n"] for r in c["rows"])
    assert with_value <= n_low and (("warning" in c) == (with_value > 0))


def test_describe_and_list(atlas):
    d = atlas.describe_table("trade_hs8")
    assert d["notes"] and d["columns"] and "Pakistan Data Atlas" in d["citation"] and len(d["sample"]) == 3
    assert atlas.list_tables(kind="geography")["count"] >= 1
    with pytest.raises(m.AtlasError, match="Did you mean"):
        atlas.describe_table("trade_hs")


@pytest.fixture()
def site(tmp_path):
    """The warehouse served over HTTP, as the site serves it, with a log of what was asked for."""
    import functools
    import http.server
    import threading

    asked = []

    class H(http.server.SimpleHTTPRequestHandler):
        def log_message(self, *a):
            asked.append(self.path.split("?")[0].lstrip("/"))

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(H, directory=str(m.default_warehouse())))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}", asked, tmp_path / "cache"
    srv.shutdown()


def test_remote_warehouse_fetches_only_what_is_asked_for(site, atlas):
    url, asked, cache = site
    remote = m.Atlas(m.RemoteWarehouse(url, cache))
    assert asked == ["catalog.json"] and len(remote.tables) == len(atlas.tables)
    assert remote.list_tables()["count"] == len(atlas.tables) and asked == ["catalog.json"]
    sql = "SELECT rank, name, mpi FROM mpi_districts ORDER BY rank LIMIT 5"
    assert remote.query_sql(sql)["rows"] == atlas.query_sql(sql)["rows"]
    assert asked == ["catalog.json", "mpi_districts.parquet"]
    assert remote.district_profile("Attock", "fertility")["values"] == atlas.district_profile("Attock", "fertility")["values"]
    remote.query_sql(sql)
    assert asked == ["catalog.json", "mpi_districts.parquet", "district_indicators.parquet"]  # nothing fetched twice
    with pytest.raises(m.AtlasError):  # still locked to the cache folder
        remote.query_sql("SELECT * FROM read_csv('/etc/passwd')")


def test_remote_warehouse_works_offline_from_its_cache(site):
    url, asked, cache = site
    m.Atlas(m.RemoteWarehouse(url, cache)).query_sql("SELECT count(*) FROM mpi_districts")
    offline = m.Atlas(m.RemoteWarehouse("http://127.0.0.1:9", cache))  # nothing listens here
    assert offline.query_sql("SELECT count(*) AS n FROM mpi_districts")["rows"][0]["n"] > 100
    with pytest.raises(m.AtlasError, match="Could not download"):
        offline.query_sql("SELECT count(*) FROM trade_hs8")
    with pytest.raises(SystemExit):
        m.RemoteWarehouse("http://127.0.0.1:9", cache.parent / "empty")


def test_end_to_end_over_stdio():
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    async def go():
        params = StdioServerParameters(command=sys.executable, args=[str(Path(m.__file__))])
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                init = await s.initialize()
                tools = {t.name for t in (await s.list_tools()).tools}
                res = await s.call_tool("query_sql", {"sql": "SELECT count(*) AS n FROM mpi_districts"})
                bad = await s.call_tool("query_sql", {"sql": "DROP VIEW mpi_districts"})
                return init, tools, res, bad

    init, tools, res, bad = asyncio.run(go())
    info = getattr(init, "server_info", None) or getattr(init, "serverInfo")  # mcp 2.x / 1.x
    assert info.name == "Pakistan Data Atlas" and "low_n" in (init.instructions or "")
    icons = getattr(info, "icons", None) or []
    assert [i.sizes for i in icons] == [["128x128"]] and icons[0].src.startswith("data:image/png;base64,")
    assert len(info.model_dump_json(by_alias=True)) < 16_000  # Claude drops the lot beyond this
    assert tools == {"list_tables", "describe_table", "search_indicators", "district_profile",
                     "compare_districts", "query_sql", "example_queries"}
    assert json.loads(res.content[0].text)["rows"][0]["n"] > 100
    assert "error" in json.loads(bad.content[0].text)


def test_a_map_can_be_drawn_from_the_tables_alone(atlas):
    """What an assistant does when asked for a district map: one query, every shape, no file from the user."""
    ex = next(e for e in atlas.example_queries()["examples"] if "district shapes" in e["title"])
    r = atlas.query_sql(ex["sql"], max_rows=200)
    assert r["row_count"] == 156 and not r["truncated"]
    assert len(json.dumps(r)) < 50_000  # has to fit in a conversation
    shape = re.compile(r"(M\d+ \d+l(-?\d+[ -]?)+z)+")
    assert all(shape.fullmatch(x["svg_path"]) for x in r["rows"])
    assert "district_boundaries" in m.INSTRUCTIONS and "boundary file" in m.INSTRUCTIONS
    assert "district_boundaries" in {t["name"] for t in atlas.list_tables(search="map")["tables"]}


def test_every_district_table_lands_on_the_shapes(atlas):
    one = lambda sql: list(atlas.query_sql(sql)["rows"][0].values())[0]  # noqa: E731
    for t in ("district_indicators", "health_access_district", "mpi_districts"):  # mpi_districts: one row for all Karachi
        assert one(f"SELECT count(DISTINCT district_key) AS n FROM {t} WHERE district_key <> 'karachi' "
                   "AND district_key NOT IN (SELECT district_key FROM district_boundaries)") == 0, t
    codes = "'146','147','148','149','150','154','166'"
    assert one(f"SELECT count(*) AS n FROM district_boundaries WHERE district_code IN ({codes})") == 7
    assert "146, 147, 148, 149, 150, 154 and 166" in atlas.tables["district_boundaries"]["notes"]
    # The same pairs the site's own map uses, which are built separately.
    assert one("SELECT count(*) AS n FROM (SELECT DISTINCT source_key, unnest(string_split(map_key, ' ')) AS code "
               "FROM place_indicators WHERE level = 'district' AND group_key = 'mpi') p "
               "LEFT JOIN district_boundaries b ON b.district_code = p.code AND b.district_key = p.source_key "
               "WHERE b.district_code IS NULL") == 0
    # Azad Jammu & Kashmir and Gilgit-Baltistan are always drawn.
    assert one("SELECT count(*) AS n FROM district_boundaries WHERE NOT in_census_2023") == 20


def _map(atlas, title):
    sql = next(e["sql"] for e in atlas.example_queries()["examples"] if title in e["title"])
    r = atlas.query_sql(sql, max_rows=200)
    assert r["row_count"] == 156 and not r["truncated"], title
    assert len({x["district"] for x in r["rows"]}) == 156, title  # each shape once
    return {x["district"]: x for x in r["rows"]}


def test_an_indicator_map_keeps_the_districts_with_no_value(atlas):
    """A long table: a row per indicator and year, so the choice has to be made before the join."""
    rows = _map(atlas, "female literacy")
    have = atlas.query_sql("SELECT count(DISTINCT b.district_code) AS n FROM district_boundaries b JOIN district_indicators i "
                           "USING (district_key) WHERE i.group_key = 'literacy' AND i.indicator = 'literacy_ratio_female' "
                           "AND i.year = '2023'")["rows"][0]["n"]
    valued = [d for d, x in rows.items() if x["female_literacy_pct"] is not None]
    assert 0 < len(valued) == have < 156
    assert rows["Gilgit"]["female_literacy_pct"] is None  # drawn, and grey


def test_a_figure_for_several_districts_is_drawn_on_all_of_them(atlas):
    rows = _map(atlas, "farm credit")
    karachi = [rows[d] for d in ("Karachi Central", "Karachi East", "Karachi South", "Karachi West", "Korangi", "Malir", "Keamari")]
    assert len({x["farm_credit_rs_mn"] for x in karachi}) == 1 and karachi[0]["farm_credit_rs_mn"] > 0
    assert {x["covers_districts"] for x in karachi} == {7}
    # Every code in every table with a district_code is a shape, once split. 999 is the mouza census's "not placed".
    for name, t in atlas.tables.items():
        if name != "district_boundaries" and "district_code" in {c["name"] for c in t["columns"]}:
            lost = atlas.query_sql(f"SELECT DISTINCT code FROM (SELECT unnest(string_split(district_code, ' ')) AS code FROM {name}) "
                                   "WHERE code <> '999' AND code NOT IN (SELECT district_code FROM district_boundaries)")["rows"]
            assert not lost, (name, lost)
    lost = atlas.query_sql("SELECT DISTINCT code FROM (SELECT unnest(string_split(map_key, ' ')) AS code FROM place_indicators "
                           "WHERE level = 'district') WHERE code NOT IN (SELECT district_code FROM district_boundaries)")["rows"]
    assert not lost, lost


def test_the_map_guidance_gives_the_join_that_works(atlas):
    for text in (m.INSTRUCTIONS, atlas.tables["district_boundaries"]["notes"]):
        assert "list_contains(string_split(f.district_code, ' '), b.district_code)" in text
        assert "one row per district" in text
    assert len(m.INSTRUCTIONS) < 2_000  # some clients cut longer instructions short
