"""Re-read the Economic Census 2023 fields (ec_*) into app/data/districts.json
without a full build_dataset.py run, which re-reads every microdata layer.

The result is checked against econ_census_2023_district, the table built
separately from the same workbooks (etl/econ_census_2023/build.py): the
national totals must match or nothing is written.

Usage:
    python3 etl/rebuild_economic_census.py --raw "<raw_data>/pbs/Economic Census" [--dry-run]

Then:
    python3 etl/build_web_warehouse.py --only district_indicators
    python3 etl/places/build_all.py
    python3 etl/catalog_merge.py --refresh district_indicators place_indicators place_indicator_index
    delete the `revision` key the first step leaves in catalog.json: the site uses it as a
    cache key, and nothing later would update it
    then build_payload.py, build_profiles.py and the page builders
"""
import argparse
import json
import sys
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from build_dataset import load_economic_census  # noqa: E402

DATA = HERE.parent / "app" / "data"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", type=Path, required=True)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    parsed = load_economic_census(a.raw)
    got = tuple(sum(v[f] for v in parsed.values())
                for f in ("ec_total_establishments", "ec_total_workforce"))
    want = duckdb.sql(
        "SELECT sum(establishments), sum(workforce) FROM "
        f"'{(DATA / 'warehouse' / 'econ_census_2023_district.parquet').as_posix()}'").fetchone()
    if got != tuple(int(x) for x in want):
        sys.exit(f"totals {got} do not match PBS's {want}; nothing written")

    path = DATA / "districts.json"
    districts = json.loads(path.read_text())
    missing = sorted(set(parsed) - set(districts))
    if missing:
        sys.exit(f"no entry in districts.json for {missing}; nothing written")
    changed = 0
    for key, fields in parsed.items():
        for f, v in fields.items():
            if districts[key].get(f) != v:
                districts[key][f] = v
                changed += 1
    print(f"{len(parsed)} districts, {got[0]:,} establishments, {got[1]:,} workers; "
          f"{changed} fields changed")
    if not a.dry_run:
        path.write_text(json.dumps(districts, indent=2) + "\n")


if __name__ == "__main__":
    main()
