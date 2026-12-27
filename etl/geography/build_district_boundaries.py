#!/usr/bin/env python3
"""The district shapes as a warehouse table, so SQL and the connector can draw a map.

    python3 etl/geography/build_district_boundaries.py      # needs duckdb and shapely >= 2.1
    python3 etl/catalog_merge.py district_boundaries

The site's map draws app/data/districts_2023_geo.js and the boundaries page offers the same
geometry as GeoJSON, but neither can be reached from SQL: a reader of the connector had every
district's figures and no shapes to put them on. This writes one row per district, carrying

  geojson    the geometry exactly as the site draws it, longitude and latitude
  svg_path   a light outline on a 1000-wide drawing, small enough for an assistant to copy
             into a page. Neighbours are simplified together, so shared borders stay shared.

and both district identifiers: PBS's district_code, and the 147-district district_key that
district_indicators, health_access_district and others use (etl/places/place_map.py).
The frame is the map's: PBS 2023, with Azad Jammu & Kashmir and Gilgit-Baltistan always
present and the one polygon PBS labels outside Pakistani administration never.
"""
import json
import math
import re
import sys
from pathlib import Path

import duckdb
import shapely
from shapely.geometry import shape

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "etl" / "places"))
from place_map import ALIAS, SPLIT  # noqa: E402

APP = REPO / "app" / "data"
OUT = APP / "warehouse" / "district_boundaries.parquet"
WIDTH = 1000            # of the drawing the svg_path column is measured on
K = math.cos(math.radians(30))  # equirectangular, true at 30°N: the projection of the site's mini map
TOLERANCE = 3.0         # drawing units; 1 unit is about 1.6 km


def slug(s):
    return re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()


def polygons(g):
    """The polygon parts of a repaired geometry (repair can leave stray lines behind)."""
    parts = [p for p in shapely.get_parts(shapely.make_valid(g)) for p in shapely.get_parts(p)]
    return shapely.union_all([p for p in parts if p.geom_type == "Polygon"])


def svg(g):
    """Whole-number SVG path: absolute start, then relative steps, which are shorter."""
    out = []
    for poly in shapely.get_parts(g):
        for ring in [poly.exterior, *poly.interiors]:
            pts = []
            for x, y in ring.coords[:-1]:
                p = (round(x), round(y))
                if not pts or p != pts[-1]:
                    pts.append(p)
            if len(pts) > 1 and pts[0] == pts[-1]:
                pts.pop()
            if len(pts) < 3:
                continue
            steps = "".join(f"{b[0] - a[0]} {b[1] - a[1]} " for a, b in zip(pts, pts[1:]))
            out.append(f"M{pts[0][0]} {pts[0][1]}l{steps.strip().replace(' -', '-')}z")
    return "".join(out)


def old_keys(con, codes, names):
    """PBS district code -> (district_key on the 2015 frame, how the two relate)."""
    slugs = [r[0] for r in con.sql(f"""SELECT DISTINCT district_key FROM
        '{(APP / 'warehouse' / 'district_indicators.parquet').as_posix()}'
        WHERE district_key IS NOT NULL ORDER BY 1""").fetchall()]
    by_name = {slug(re.sub(r"\s+(DISTRICT|PROTECTED AREA)$", "", n)): c for c, n in zip(codes, names)}
    squash = {k.replace(" ", ""): c for k, c in by_name.items()}
    keys, lost = {}, []
    for s in slugs:
        if s in SPLIT:
            hits, rel = SPLIT[s], "split"
        elif s in ALIAS:
            hits, rel = [ALIAS[s]], "same"
        else:
            bare = re.sub(r" agency$", "", slug(s))
            hit = by_name.get(bare) or squash.get(bare.replace(" ", ""))
            if not hit:
                lost.append(s)
                continue
            hits, rel = [hit], "same"
        for c in hits:
            assert c in codes and c not in keys, f"{s} lands on {c} twice"
            keys[c] = (s, rel)
    return keys, lost


def main():
    js = (APP / "districts_2023_geo.js").read_text()
    feats = json.loads(js[js.index("=") + 1:].strip().rstrip(";"))["features"]
    feats.sort(key=lambda f: f["properties"]["code"])
    codes = [f["properties"]["code"] for f in feats]
    names = [f["properties"]["n"] for f in feats]
    assert len(set(codes)) == len(codes) and "000" not in codes

    con = duckdb.connect()
    keys, lost = old_keys(con, codes, names)
    assert not lost, f"no PBS district for: {', '.join(lost)}"

    geo = [polygons(shape(f["geometry"])) for f in feats]
    x0, y0, x1, y1 = shapely.total_bounds(geo)
    s = WIDTH / ((x1 - x0) * K)
    height = round((y1 - y0) * s)
    flat = shapely.transform(geo, lambda p: (p - [x0, y1]) * [K * s, -s])
    light = shapely.coverage_simplify(flat, TOLERANCE)

    rows = []
    for f, g, small, big in zip(feats, geo, light, flat):
        p = f["properties"]
        path = svg(small) or svg(big)       # a city district can vanish when simplified
        assert path, f"{p['n']} has no outline"
        at = shapely.point_on_surface(max(shapely.get_parts(big), key=lambda q: q.area))
        key, rel = keys.get(p["code"], (None, None))
        rows.append((p["code"], re.sub(r"\s+DISTRICT$", "", p["n"]).title(), p["p"].title(), key, rel,
                     not p.get("nc"), path, round(at.x), round(at.y),
                     json.dumps(f["geometry"], separators=(",", ":"))))
    con.execute("""CREATE TABLE t(district_code VARCHAR, district VARCHAR, province VARCHAR,
        district_key VARCHAR, key_relation VARCHAR, in_census_2023 BOOLEAN, svg_path VARCHAR,
        label_x INTEGER, label_y INTEGER, geojson VARCHAR)""")
    con.executemany("INSERT INTO t VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
    con.execute(f"COPY (SELECT * FROM t ORDER BY district_code) TO '{OUT.as_posix()}' (FORMAT parquet, COMPRESSION zstd)")
    print(f"{len(rows)} districts, viewBox 0 0 {WIDTH} {height}, svg_path {sum(len(r[6]) for r in rows):,} characters, "
          f"geojson {sum(len(r[9]) for r in rows):,}; {OUT.stat().st_size / 1e3:.0f} KB")
    print("no district_key:", ", ".join(r[1] for r in rows if not r[3]) or "none")
    return height


if __name__ == "__main__":
    main()
