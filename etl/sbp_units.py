#!/usr/bin/env python3
"""The scale behind SBP's "PKR" and "USD".

EasyData's catalogue gives a currency and no scale, and the scale differs between
datasets: the debt tables are in billions of rupees, the monetary surveys in
millions, trade by commodity in thousands of dollars. Read as one, they are out by
a factor of a thousand. This adds `unit_scale` to sbp_series_catalog: what one unit
of `value` is worth, so value x the scale is rupees or dollars.

A dataset is listed only where its totals agree with another source
(tests/test_sbp_units.py). Anything else is left empty, which means not
checked, not "ones".

    python3 etl/sbp_units.py        add the column in place and update catalog.json

build_web_warehouse.py applies the same table when it rebuilds from source.
"""
import json
from pathlib import Path

BN, MN, TH, ONE = "billion", "million", "thousand", "one"
SCALE = {
    "TS_GP_BAM_CENGOVTD_M": BN, "TS_GP_BAM_PKDLP_Q": BN, "TS_GP_PF_CPRE_Y": BN,
    "TS_GP_BAM_DCS_M": MN, "TS_GP_BAM_M2_Q": MN, "TS_GP_BAM_M3_M": MN,
    "TS_GP_BAM_ADVDEP_HY": MN, "TS_GP_MFS_ASTQLTYB_Q": MN, "TS_GP_MFS_SGADVNPL_Q": MN,
    "TS_GP_PDL_NSSOA_M": MN, "TS_GP_PF_SPF_Y": MN, "TS_GP_RLS_PAKGDP15_Y": MN,
    "TS_GP_RS_QGDP1516_Q": MN,
    "TS_GP_BOP_BPM6SUM_M": MN, "TS_GP_BOP_WR_M": MN, "TS_GP_BOP_XMGS_M": MN,
    "TS_GP_ES_KSORDA_M": MN, "TS_GP_ES_SWR_M": MN, "TS_GP_EXT_PAKRES_M": MN,
    "TS_GP_BOP_MRECCG_M": TH, "TS_GP_BOP_XRECCG_M": TH,
    "TS_GP_ER_FAERPKR_M": ONE, "TS_GP_RL_CCSIND_M": ONE,   # rupees per currency unit; price of an item
}
FACTOR = {BN: 1e9, MN: 1e6, TH: 1e3, ONE: 1}
DESCRIPTION = ("for PKR and USD series, what one unit of value is worth: billion, million, thousand or one. "
               "Worked out by Pakistan Data Atlas, not given by SBP; empty where not checked")
NOTE = ("SCALE: SBP's unit names a currency and not a scale, and the scale differs between datasets (debt in "
        "billions of rupees, monetary surveys in millions, trade by commodity in thousands of dollars). Use "
        "`unit_scale` before comparing across datasets; where it is empty the scale has not been checked. ")


def scale_sql(alias="c"):
    """SQL for the column, for a query over the SBP catalogue."""
    whens = " ".join(f"WHEN '{d}' THEN '{s}'" for d, s in SCALE.items())
    return (f"CASE WHEN {alias}.unit IN ('PKR', 'USD') THEN CASE {alias}.dataset_code {whens} END END "
            "AS unit_scale")


def main():
    import duckdb
    w = Path(__file__).resolve().parent.parent / "app" / "data" / "warehouse"
    path, tmp = w / "sbp_series_catalog.parquet", w / "sbp_series_catalog.tmp"
    con = duckdb.connect()
    cols = [r[0] for r in con.sql(f"DESCRIBE SELECT * FROM '{path.as_posix()}'").fetchall()]
    keep = ", ".join(f'c."{c}"' for c in cols if c != "unit_scale")
    con.execute(f"COPY (SELECT {keep}, {scale_sql()} FROM '{path.as_posix()}' c ORDER BY subject_area, dataset_code, series_key) "
                f"TO '{tmp.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 12)")
    tmp.replace(path)

    # sample rows are positional
    sp = w / "catalog_samples.json"
    samples = json.loads(sp.read_text())
    scale = dict(con.sql(f"SELECT series_key, unit_scale FROM '{path.as_posix()}'").fetchall())
    samples["sbp_series_catalog"] = [r[:len(cols) - ("unit_scale" in cols)] + [scale[r[0]]]
                                     for r in samples["sbp_series_catalog"]]
    sp.write_text(json.dumps(samples, ensure_ascii=False, separators=(",", ":")))

    cp = w / "catalog.json"
    cat = json.loads(cp.read_text())
    t = next(t for t in cat["tables"] if t["name"] == "sbp_series_catalog")
    t["bytes"] = path.stat().st_size
    if NOTE not in t["notes"]:
        t["notes"] = NOTE + t["notes"]
    t["columns"] = [c for c in t["columns"] if c["name"] != "unit_scale"]
    t["columns"].append({"name": "unit_scale", "type": "VARCHAR", "description": DESCRIPTION, "derived": True})
    o = next(t for t in cat["tables"] if t["name"] == "sbp_observations")
    o["notes"] = o["notes"].replace("read `unit` before summing", "read `unit` and `unit_scale` before summing")
    from catalog_meta import provenance_of
    t["provenance"] = provenance_of("sbp_series_catalog", [c["name"] for c in t["columns"]])
    cp.write_text(json.dumps(cat, indent=1, ensure_ascii=False))
    n = con.sql(f"SELECT unit_scale, count(*) FROM '{path.as_posix()}' GROUP BY 1 ORDER BY 1").fetchall()
    print("  sbp_series_catalog:", n)


if __name__ == "__main__":
    main()
