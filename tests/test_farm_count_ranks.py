"""Districts whose Agricultural Census 2024 farm count is implausible are shown but not ranked."""
import json
from pathlib import Path

import duckdb

APP = Path(__file__).resolve().parent.parent / "app" / "data"
W = APP / "warehouse"


def flagged():
    return {r[0] for r in duckdb.sql(
        f"SELECT district_code FROM '{W / 'agri_census_2024_district.parquet'}' "
        "WHERE farms_implausible AND district_code IS NOT NULL").fetchall()}


def test_places_mark_the_count_and_drop_the_household_rate():
    rows = duckdb.sql(
        f"SELECT map_key, indicator, relation FROM '{W / 'place_indicators.parquet'}' "
        "WHERE group_key = 'agriFarms'").fetchall()
    bad = flagged()
    assert bad
    assert {k for k, i, r in rows if i == "farms" and r == "implausible"} == bad
    assert not bad & {k for k, i, _ in rows if i in ("farms_per_100_rural_hh", "avg_farm_size_ac")}


def test_profiles_rank_only_the_plausible_counts():
    p = json.loads((APP / "district_profiles.json").read_text())
    bad = flagged()
    recs = {d["code"]: d["values"]["farms"] for d in p["districts"] if "farms" in d["values"]}
    assert {c for c, r in recs.items() if r["r"] is None} == bad
    ranks = sorted(r["r"] for r in recs.values() if r["r"] is not None)
    assert ranks == list(range(1, len(recs) - len(bad) + 1))
    assert p["indicators"]["farms"]["n"] == len(ranks)
