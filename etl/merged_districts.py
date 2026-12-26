#!/usr/bin/env python3
"""The seven former tribal agencies are districts of Khyber Pakhtunkhwa.

FATA was merged into the province in May 2018 (25th Amendment). The boundary file
behind the district keys (app/data/pakistan_districts_province_boundries.geojson)
predates that, so it still gives them FATA as their province and "Agency" names.
build_dataset.py corrects both as it reads the file.

What stays as it was: the join keys ("bajaur agency"), which every table shares,
and the tables that report the 2017 census and earlier, where FATA was a
territory of its own and is the right label.

Run directly to correct the files already built from the old labels:

    python3 etl/merged_districts.py
    python3 etl/build_web_warehouse.py --only district_indicators
    python3 etl/catalog_merge.py --refresh district_indicators mpi_districts tehsil_satellite
    delete the `revision` key the second step leaves in catalog.json
"""
import json
import re
from pathlib import Path

OLD = "Federally Administered Tribal Areas"
NEW = "Khyber Pakhtunkhwa"
DISTRICTS = ("Bajaur", "Khyber", "Kurram", "Mohmand", "North Waziristan", "Orakzai",
             "South Waziristan")
KEYS = {f"{d.lower()} agency": d for d in DISTRICTS}


def current(key, name, province):
    """(display name, province) as they stand since the merger."""
    if key in KEYS:
        return KEYS[key], NEW
    return name, NEW if province == OLD else province


def _relabel_js(path):
    """Payloads that carry `prov` per unit, and `name` per district."""
    text = path.read_text(encoding="utf-8")
    new, provinces = re.subn(rf'"prov":(\s*)"{OLD}"', rf'"prov":\1"{NEW}"', text)
    names = 0
    for key, name in KEYS.items():
        new, n = re.subn(rf'("{key}":\{{"name":)"[^"]*"', rf'\1"{name}"', new)
        names += n
    if OLD in new:
        raise SystemExit(f"{path.name}: {OLD} is still there")
    path.write_text(new, encoding="utf-8")
    print(f"  {path.name}: {provinces} provinces, {names} names")


def main():
    import duckdb

    data = Path(__file__).resolve().parent.parent / "app" / "data"

    path = data / "districts.json"
    districts = json.loads(path.read_text())
    for key, rec in districts.items():
        rec["_display_name"], rec["_province"] = current(
            key, rec.get("_display_name"), rec.get("_province"))
    path.write_text(json.dumps(districts, indent=2) + "\n")

    for name in ("poverty_data.js", "mouza_data.js", "tehsils_geo.js"):
        _relabel_js(data / name)

    # mpi_districts and tehsil_satellite are straight copies of poverty_data.js; their
    # full build needs every other source, so the two columns are corrected in place.
    names = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in KEYS.items())
    prov = f"CASE prov WHEN '{OLD}' THEN '{NEW}' ELSE prov END AS prov"
    for table, replace, order in (
            ("mpi_districts", f"CASE district_key {names} ELSE name END AS name, {prov}", "rank"),
            ("tehsil_satellite", prov, "prov, dk, name")):
        path = data / "warehouse" / f"{table}.parquet"
        tmp = path.with_suffix(".tmp")
        duckdb.sql(f"SELECT * REPLACE ({replace}) FROM '{path.as_posix()}' ORDER BY {order}"
                   ).write_parquet(tmp.as_posix(), compression="zstd")
        tmp.replace(path)
        print(f"  {table}.parquet")


if __name__ == "__main__":
    main()
