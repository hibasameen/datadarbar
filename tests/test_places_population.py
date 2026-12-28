"""The quick-opening maps must agree with the original census queries."""
import json
from pathlib import Path

import duckdb

from etl.places.build_payload import build_population

DATA = Path(__file__).resolve().parents[1] / 'app' / 'data'
WAREHOUSE = DATA / 'warehouse'


def payload(name):
    text = (DATA / f'{name}.js').read_text()
    return json.loads(text.split('window.DD_' + name.upper() + '=', 1)[1].strip().rstrip(';'))


def test_population_files_current(tmp_path):
    with duckdb.connect() as db:
        build_population(db, WAREHOUSE, tmp_path)
    for name in ('tehsil_population_2023.js', 'population_history.js'):
        assert (tmp_path / name).read_bytes() == (DATA / name).read_bytes()


def test_default_tehsil_population_matches_census():
    rows = payload('tehsil_population_2023')
    original = duckdb.sql(f"""
        SELECT map_key, value, unit, map_weight, map_relation, map_note
        FROM '{WAREHOUSE / "census_panel_2023.parquet"}'
        WHERE table_id = '1' AND indicator = 'POPULATION-2023 / ALL SEXES'
          AND coalesce(col_label, '') = 'POPULATION-2023 / ALL SEXES'
          AND locality = 'all' AND sex = 'all' AND unit_type <> 'district'
          AND map_key IS NOT NULL AND value IS NOT NULL ORDER BY map_key, unit
    """).fetchall()
    assert [tuple(r[k] for k in ('k', 'v', 'u', 'w', 'rel', 'note')) for r in rows] == original
    boundaries = json.loads(
        (DATA / 'tehsils_2023_geo.js').read_text().split('window.DD_GEO_T23=')[1].strip().rstrip(';'))
    keys = {f['properties']['dds_id'] for f in boundaries['features']}
    covered = {r['k'] for r in rows}
    assert covered <= keys
    assert (len(keys), len(covered), sum(r['v'] for r in rows)) == (649, 591, 241499431)


def test_population_history_matches_warehouse():
    rows = payload('population_history')
    original = duckdb.sql(f"""
        SELECT level, map_key, place, today, census_year::INTEGER, population::DOUBLE
        FROM '{WAREHOUSE / "census_population_history.parquet"}'
        ORDER BY census_year, level, map_key, place
    """).fetchall()
    assert [tuple(r[k] for k in ('level', 'map_key', 'place', 'today', 'y', 'v'))
            for r in rows] == original
