#!/usr/bin/env python3
"""Organised-violence events in Pakistan, and district-year totals, from UCDP GED 26.1.

    python3 etl/ucdp_ged/build.py [--raw DIR] [--out DIR]      # needs duckdb, shapely
    python3 etl/catalog_merge.py ucdp_ged

Reads ged261-csv.zip as Uppsala publishes it (https://ucdp.uu.se/downloads/ged/ged261-csv.zip,
CC BY 4.0) and writes

  conflict_events          one row per event UCDP places in Pakistan, 1989-2025
  conflict_district_year   events and deaths by district and year, every year filled

Placing an event in a district. UCDP names the second-order unit (adm_2) and gives
coordinates. The name decides; the coordinates are only a check. They agree for most events,
but UCDP's gazetteer has a few towns in the wrong place: Sui (Dera Bugti) is plotted in Gwadar,
some 750 km away, and Mach (Kachhi) in Khuzdar, so a point-in-polygon join puts those events in
the wrong district. coord_gap_km records the distance for each event.

Only events UCDP locates to a district or better (where_prec 1 to 3) are placed. Codes 4 to 6
(province, a border or other fuzzy feature, country) stay in conflict_events with no district.

Districts are PBS 2023, except where UCDP's name covers several of them: Karachi (seven),
Kohistan (three), Chitral, Skardu, Kalat with Surab, Loralai with Duki, and Killa Abdullah with
Chaman are one unit each, with every code in district_code.
"""
import argparse
import csv
import hashlib
import io
import json
import re
import zipfile
from pathlib import Path

import duckdb
import shapely
from shapely.geometry import Point, shape

REPO = Path(__file__).resolve().parents[2]
SHA256 = '8c941d84954e555ee2e54f40fa04d9203bf1e2f962203d0a9930966c4947c667'
FIRST, LAST = 1989, 2025

# Units made of several 2023 districts: name -> its districts as district_boundaries names them.
GROUPS = {
    'Karachi': ['Karachi Central', 'Karachi East', 'Karachi South', 'Karachi West', 'Keamari',
                'Korangi', 'Malir'],
    'Kohistan': ['Upper Kohistan', 'Lower Kohistan', 'Kolai Palas Kohistan'],
    'Chitral': ['Upper Chitral', 'Lower Chitral'],
    'Skardu, Shigar and Kharmang': ['Skardu', 'Shigar', 'Kharmang'],
    'Kalat and Surab': ['Kalat', 'Surab'],
    'Loralai and Duki': ['Loralai', 'Duki'],
    'Killa Abdullah and Chaman': ['Killa Abdullah', 'Chaman'],
    'Hunza and Nagar': ['Hunza', 'Nagar'],
}
# UCDP's name, less "district" or "agency" -> the unit, where they differ.
ALIAS = {
    'Bolan': 'Kachhi', 'Chaman': 'Killa Abdullah and Chaman', 'Killa Abdullah': 'Killa Abdullah and Chaman',
    'Kalat': 'Kalat and Surab', 'Sorab': 'Kalat and Surab', 'Loralai': 'Loralai and Duki',
    'Dukki': 'Loralai and Duki', 'Skardu': 'Skardu, Shigar and Kharmang', 'Taunsa': 'Dera Ghazi Khan',
    'Hattian Bala': 'Jhelum Valley', 'Jafarabad': 'Jaffarabad', 'Malakand': 'Malakand Protected Area',
    'Musa Khel': 'Musakhel', 'Neelam': 'Neelum',
    # The Frontier Regions were merged into the districts they adjoined in 2018.
    'FR Bannu - Mir Ali': 'Bannu', 'FR Kohat': 'Kohat', 'FR Peshawar': 'Peshawar',
    'FR Tank - Jandola': 'Tank',
}
VIOLENCE = {'1': 'state-based', '2': 'non-state', '3': 'one-sided'}


def read_pakistan(path):
    raw = path.read_bytes()
    got = hashlib.sha256(raw).hexdigest()
    assert got == SHA256, f'{path.name} is not the file this was written for (sha256 {got})'
    z = zipfile.ZipFile(io.BytesIO(raw))
    name, = [n for n in z.namelist() if n.lower().endswith('.csv')]
    with z.open(name) as f:
        rows = [r for r in csv.DictReader(io.TextIOWrapper(f, 'utf-8-sig', newline='')) if r['country'] == 'Pakistan']
    assert len(rows) == 9077, len(rows)
    assert sum(int(r['best']) for r in rows) == 50685
    assert len({r['id'] for r in rows}) == len(rows), 'duplicate event ids'
    return rows


def units(con, wh):
    """name -> dict(code, province, key, geom) for every unit."""
    d = {}
    for code, name, prov, key, gj in con.sql(f"""SELECT district_code, district, province, district_key, geojson
            FROM '{(wh / 'district_boundaries.parquet').as_posix()}' ORDER BY district_code""").fetchall():
        assert name not in d, name
        d[name] = dict(code=code, province=prov, key=key, geom=shapely.make_valid(shape(json.loads(gj))))
    assert len(d) == 156
    for g, parts in GROUPS.items():
        ps = [d.pop(p) for p in parts]
        keys = {p['key'] for p in ps}
        d[g] = dict(code=' '.join(sorted(p['code'] for p in ps)), province=ps[0]['province'],
                    key=keys.pop() if len(keys) == 1 else None,
                    geom=shapely.union_all([p['geom'] for p in ps]))
    assert len(d) == 156 - sum(len(v) - 1 for v in GROUPS.values())
    return d


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--raw', default=str(REPO.parent / 'raw_data' / 'ucdp_ged_26_1'))
    ap.add_argument('--out', default=str(REPO / 'app' / 'data' / 'warehouse'))
    a = ap.parse_args()
    out = Path(a.out)
    con = duckdb.connect()
    con.execute('SET threads TO 1')
    U = units(con, REPO / 'app' / 'data' / 'warehouse')

    ev = []
    for r in read_pakistan(Path(a.raw) / 'ged261-csv.zip'):
        i = lambda k: int(r[k])
        prec, adm2 = i('where_prec'), r['adm_2'].strip()
        unit = None
        if prec <= 3:
            if adm2:
                bare = re.sub(r'\s+(district|agency|Distrcit)$', '', adm2)
                unit = ALIAS.get(bare, bare)
                assert unit in U, f'{adm2!r} has no unit'
            elif r['adm_1'] == 'Islamabad Capital territory':
                unit = 'Islamabad'
        lon, lat = float(r['longitude']), float(r['latitude'])
        gap = None
        if unit:
            # Degrees to km with one factor: close enough for a check of this kind.
            gap = round(U[unit]['geom'].distance(Point(lon, lat)) * 105, 1)
        u = U.get(unit, {})
        parts = [i('deaths_a'), i('deaths_b'), i('deaths_civilians'), i('deaths_unknown')]
        assert sum(parts) == i('best'), r['id']
        assert r['date_start'][:4] == r['date_end'][:4] == r['year'], r['id']
        ev.append((i('id'), i('year'), r['date_start'][:10], r['date_end'][:10], i('date_prec'),
                   VIOLENCE[r['type_of_violence']], r['conflict_name'], r['dyad_name'], r['side_a'], r['side_b'],
                   u.get('code'), unit, u.get('key'), u.get('province'),
                   r['adm_1'] or None, adm2 or None, r['where_coordinates'] or None, prec, lat, lon, gap,
                   i('best'), i('low'), i('high'), *parts, i('event_clarity'),
                   r['active_year'].strip().lower() in ('1', 'true')))

    con.execute("""CREATE TABLE ev (event_id BIGINT, year INTEGER, date_start DATE, date_end DATE, date_prec INTEGER,
        violence_type TEXT, conflict TEXT, dyad TEXT, side_a TEXT, side_b TEXT,
        district_code TEXT, district TEXT, district_key TEXT, province TEXT,
        ucdp_adm_1 TEXT, ucdp_adm_2 TEXT, place TEXT, where_prec INTEGER, latitude DOUBLE, longitude DOUBLE,
        coord_gap_km DOUBLE, deaths_best INTEGER, deaths_low INTEGER, deaths_high INTEGER,
        deaths_side_a INTEGER, deaths_side_b INTEGER, deaths_civilians INTEGER, deaths_unknown INTEGER,
        event_clarity INTEGER, active_year BOOLEAN)""")
    con.executemany(f"INSERT INTO ev VALUES ({','.join('?' * 30)})", ev)
    con.execute('CREATE TABLE u (district_code TEXT, district TEXT, district_key TEXT, province TEXT)')
    con.executemany('INSERT INTO u VALUES (?,?,?,?)', [(v['code'], k, v['key'], v['province']) for k, v in U.items()])

    con.execute('CREATE TABLE conflict_events AS SELECT * FROM ev ORDER BY date_start, event_id')
    n = lambda c, t: f"coalesce(count(e.event_id) FILTER (WHERE violence_type = '{t}'), 0)::INTEGER AS {c}"
    s = lambda c, x, w='true': f"coalesce(sum({x}) FILTER (WHERE {w}), 0)::INTEGER AS {c}"
    con.execute(f"""CREATE TABLE conflict_district_year AS
        SELECT u.district_code, u.district, u.district_key, u.province, y.year::INTEGER AS year,
               count(e.event_id)::INTEGER AS events, {n('events_state_based', 'state-based')},
               {n('events_non_state', 'non-state')}, {n('events_one_sided', 'one-sided')},
               {s('deaths_best', 'deaths_best')}, {s('deaths_low', 'deaths_low')}, {s('deaths_high', 'deaths_high')},
               {s('deaths_state_based', 'deaths_best', "violence_type = 'state-based'")},
               {s('deaths_non_state', 'deaths_best', "violence_type = 'non-state'")},
               {s('deaths_one_sided', 'deaths_best', "violence_type = 'one-sided'")},
               {s('deaths_civilians', 'deaths_civilians')}, {s('deaths_unknown', 'deaths_unknown')}
        FROM u CROSS JOIN range({FIRST}, {LAST + 1}) y(year)
        LEFT JOIN ev e ON e.district = u.district AND e.year = y.year
        GROUP BY ALL ORDER BY 1, 5""")

    # What went in equals what came out.
    one = lambda q: con.sql(q).fetchone()
    assert one('SELECT sum(events), sum(deaths_best), sum(deaths_high) FROM conflict_district_year') == \
        one('SELECT count(*), sum(deaths_best), sum(deaths_high) FROM ev WHERE district IS NOT NULL')
    assert one('SELECT count(*) FROM conflict_district_year')[0] == len(U) * (LAST - FIRST + 1)
    assert one("""SELECT count(*) FROM conflict_district_year WHERE events <> events_state_based + events_non_state
        + events_one_sided OR deaths_best <> deaths_state_based + deaths_non_state + deaths_one_sided""")[0] == 0

    out.mkdir(parents=True, exist_ok=True)
    for t in ('conflict_events', 'conflict_district_year'):
        p = out / f'{t}.parquet'
        con.execute(f"COPY {t} TO '{p.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 12)")
        print(f"  {t:24s} {one(f'SELECT count(*) FROM {t}')[0]:>7,} rows  {p.stat().st_size / 1e3:7.1f} KB")
    for q in ("""SELECT count(*) AS events, sum(deaths_best) AS deaths, count(district) AS placed,
                 sum(deaths_best) FILTER (WHERE district IS NOT NULL) AS deaths_placed,
                 count(*) FILTER (WHERE coord_gap_km > 25) AS coords_over_25km_out FROM ev""",
              """SELECT year, count(*) AS events, sum(deaths_best) AS deaths,
                 coalesce(sum(deaths_best) FILTER (WHERE district IS NULL), 0) AS deaths_unplaced
                 FROM ev GROUP BY 1 ORDER BY 1"""):
        con.sql(q).show(max_rows=60)


if __name__ == '__main__':
    main()
