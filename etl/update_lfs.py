#!/usr/bin/env python3
"""Refresh the Labour Force Survey fields in districts.json without the full build.

    python3 etl/update_lfs.py "<raw_data>/pbs/Microdata/LFS"
    python3 etl/build_web_warehouse.py --only district_indicators

The full build needs every source; this needs only the two LFS microdata files. It runs the
same loaders, which stop if PBS's national figures are not reproduced, and also drops the
stored census changes named in comparability.py.
"""
import json
import sys
from pathlib import Path

import build_dataset as b
from comparability import drop_changes

OUT = Path(__file__).resolve().parent.parent / "app" / "data" / "districts.json"


def main(lfs_dir):
    data = json.loads(OUT.read_text())
    pop = b._load_census_pop(data)
    for load, prefix in ((b.load_lfs_2021, "lfs21_"), (b.load_lfs_2025, "lfs25_")):
        new = load(Path(lfs_dir), census_pop=pop)
        for child, parent in b._SUCCESSOR_DISTRICTS.items():
            new.setdefault(child, {**new[parent], f"{prefix}inherited_from": parent})
        for key, rec in data.items():
            fresh = new.get(key, {})
            for field in [f for f in rec if f.startswith(prefix) and f not in fresh]:
                del rec[field]
            rec.update(fresh)          # in place, so the file keeps its order
    print(f"  {drop_changes(data)} census changes dropped")
    OUT.write_text(json.dumps(data, indent=2) + "\n")


if __name__ == "__main__":
    main(sys.argv[1])
