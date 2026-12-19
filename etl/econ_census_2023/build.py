#!/usr/bin/env python3
"""Economic Census 2023: PBS's district tables, read from its Excel workbooks.

    python3 etl/econ_census_2023/build.py [--raw DIR] [--out DIR]

PBS published four tables per province, one block per district:
  Table 1  establishments and workforce by PSIC section
  Table 2  establishments and workforce by unit type
  Table 3  establishments by PSIC section and size (under 10 workers, 10 and above)
  Table 4  establishments by unit type and size
Fifteen workbooks: all four tables for Punjab, Sindh and Balochistan, and Tables 1, 2
and 4 for Khyber Pakhtunkhwa (its Table 3 is not among the files). Islamabad, Azad
Jammu & Kashmir and Gilgit-Baltistan have no workbook.

Writes three Parquet tables to app/data/warehouse:
  econ_census_2023_psic       district x PSIC section   (Tables 1 and 3)
  econ_census_2023_unit_type  district x unit type      (Tables 2 and 4)
  econ_census_2023_district   district totals from each table, and whether they agree

No figure is changed. A row PBS did not print is not added (PBS: a missing PSIC row
means no establishments were reported). Needs openpyxl, pandas and duckdb.
"""
import argparse, collections, glob, json, os, re
from pathlib import Path

import duckdb, openpyxl, pandas as pd

REPO = Path(__file__).resolve().parents[2]

PSIC = [  # section, codes, PBS's label
    ("A", "01-03", "Agriculture, forestry and fishing"),
    ("B", "05-09", "Mining and quarrying"),
    ("C", "10-33", "Manufacturing"),
    ("D", "35", "Electricity, gas, steam and air conditioning supply"),
    ("E", "36-39", "Water supply; sewerage, waste management and remediation activities"),
    ("F", "41-43", "Construction"),
    ("G", "45-47", "Wholesale and retail trade; repair of motor vehicles and motorcycles"),
    ("H", "49-53", "Transportation and storage"),
    ("I", "55-56", "Accommodation and food service activities"),
    ("J", "58-63", "Information and communication"),
    ("K", "64-66", "Financial and insurance activities"),
    ("L", "68", "Real estate activities"),
    ("M", "69-75", "Professional, scientific and technical activities"),
    ("N", "77-82", "Administrative and support service activities"),
    ("O", "84", "Public administration and defence; compulsory social security"),
    ("P", "85", "Education"),
    ("Q", "86-88", "Human health and social work activities"),
    ("R", "90-93", "Arts, entertainment and recreation"),
    ("S", "94-96", "Other service activities"),
    ("U", "99", "Activities of extraterritorial organizations and bodies"),
]
PSIC_BY_CODE = {c: (s, c, l) for s, c, l in PSIC}
PSIC_ORDER = {s: i for i, (s, _, _) in enumerate(PSIC)}
UNIT = {2: "Old homes /Orphanage", 3: "Hostel", 4: "Hotel", 6: "Hospital", 7: "Maddrasa",
        8: "School", 9: "College", 10: "University", 11: "Masjid", 12: "Shop Retail",
        13: "Shop Wholesale", 14: "Shop Service", 15: "Shop Production", 16: "Factory",
        17: "Semi Govt. Office", 18: "Govt. Office", 19: "Post Office", 20: "Bank",
        21: "Police Station/Chowki/Check-Post", 22: "Cattle Farming", 24: "Others"}
ALIAS = {  # spellings in the workbooks -> the PBS 2023 district name
    "DERABUGTI": "DERA BUGTI", "GAWADAR": "GWADAR", "JHALMAGSI": "JHAL MAGSI",
    "SOHBATOUR": "SOHBATPUR", "ZOHB": "ZHOB", "ABBOTABAD": "ABBOTTABAD", "BATGRAM": "BATAGRAM",
    "MALAKAND": "MALAKAND PROTECTED AREA", "NORTH WAZIRSTAN": "NORTH WAZIRISTAN",
    "NOWSHEHRA": "NOWSHERA", "SAWABI": "SWABI", "SAWAT": "SWAT",
    "SOUTH WAZIRSTAN": "SOUTH WAZIRISTAN", "JEHLUM": "JHELUM", "JHUNG": "JHANG",
    "MANDIBAHAUDIN": "MANDI BAHAUDDIN", "PAKPATAN": "PAKPATTAN", "TOBATEK SINGH": "TOBA TEK SINGH",
    "MIRPUR": "MIRPUR KHAS", "NAUSHAHRO": "NAUSHAHRO FEROZE",
}


def norm(s):
    s = re.sub(r"\s+", " ", re.sub(r"\bDISTRICT\b", "", s.upper())).strip()
    return ALIAS.get(s, s)


def num(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).replace(",", "").strip()
    try:
        return float(s)
    except ValueError:
        return None


def province_of(fn):
    f = fn.lower()
    return ("PUNJAB" if "punjab" in f else "SINDH" if "sindh" in f
            else "BALOCHISTAN" if "baloch" in f else "KHYBER PAKHTUNKHWA")


def psic_code(c):
    if c is None or str(c).strip().upper() in ("", "NULL"):
        return None
    c = str(c).replace(" to ", "-").replace(" ", "")
    return "-".join(x.zfill(2) for x in c.split("-"))


def read_blocks(path):
    """One workbook -> (table number, [block]); a block is a district's rows."""
    ws = openpyxl.load_workbook(path, data_only=True).worksheets[0]
    rows = [[ws.cell(r, c).value for c in range(1, ws.max_column + 1)]
            for r in range(1, ws.max_row + 1)]
    title = next(str(v).strip() for v in rows[0] if v is not None)
    tno = int(re.search(r"table\s*(\d)", title, re.I).group(1))
    blocks, cur, hdr = [], None, None
    for ri, r in enumerate(rows, 1):
        ne = [(i, v) for i, v in enumerate(r) if v is not None and str(v).strip() != ""]
        if not ne or ri == 1:
            continue
        texts = [str(v).strip() for _, v in ne]
        if any(t.lower() == "description" for t in texts):
            hdr = {t.lower().replace(".", ""): i for (i, _), t in zip(ne, texts)}
            continue
        if len(ne) == 1 and isinstance(ne[0][1], str):
            t = texts[0]
            if t.startswith(("*", "v\xa0", "Note")) or len(t) > 60:
                continue                         # footnotes
            cur = {"district": t, "rows": [], "first_row": ri}
            blocks.append(cur)                   # the header row is sometimes omitted (Sanghar,
            continue                             # Sindh Table 2): the last one printed still applies
        if hdr is None or cur is None:
            raise SystemExit(f"{path.name} row {ri}: data before a header")
        desc = r[hdr["description"]]
        ci = hdr.get("psic codes", hdr.get("unittype"))
        vals = {k: num(r[i]) for k, i in hdr.items()
                if k not in ("description", "psic codes", "unittype") and not k.startswith("sr")}
        cur["rows"].append({"row": ri, "desc": None if desc is None or not str(desc).strip()
                            else re.sub(r"\s+", " ", str(desc)).strip(),
                            "code": None if r[ci] is None else str(r[ci]).strip(), "vals": vals})
    return tno, [b for b in blocks if b["rows"]]


def split_total(block):
    """Separate PBS's total row from the category rows. The total has no label; where a
    block has more than one unlabelled row, the total is the one the rest add up to."""
    unl = [r for r in block["rows"] if r["desc"] is None]
    lab = [r for r in block["rows"] if r["desc"] is not None]
    if len(unl) == 1:
        return lab, unl[0], []
    keys = list(block["rows"][0]["vals"])
    for t in unl:
        rest = [r for r in block["rows"] if r is not t]
        if all(abs(sum(r["vals"][k] or 0 for r in rest) - (t["vals"][k] or 0)) < 0.5 for k in keys):
            return lab, t, [r for r in unl if r is not t]
    raise SystemExit(f"{block['district']}: no total row found")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default=str(REPO.parent / "raw_data/pbs/Economic Census"))
    ap.add_argument("--out", default=str(REPO / "app/data/warehouse"))
    a = ap.parse_args()
    geo = json.loads((REPO / "app/data/boundaries/pbs_districts_2023.geojson").read_text())
    G = {(f["properties"]["province"], norm(f["properties"]["name"])):
         (f["properties"]["district_code"], f["properties"]["name"]) for f in geo["features"]}

    T = collections.defaultdict(dict)      # (province, table) -> district -> block
    files = {}
    for path in sorted(Path(a.raw).glob("*.xlsx")):
        tno, blocks = read_blocks(path)
        prov = province_of(path.name)
        files[(prov, tno)] = path.name
        for b in blocks:
            b["cats"], b["total"], b["unlabelled"] = split_total(b)
            b["file"] = path.name
        for b in blocks:
            if norm(b["district"]) in T[(prov, tno)]:
                raise SystemExit(f"{path.name}: {b['district']} twice")
            T[(prov, tno)][norm(b["district"])] = b

    provinces = ["PUNJAB", "SINDH", "KHYBER PAKHTUNKHWA", "BALOCHISTAN"]
    psic_rows, unit_rows, dist_rows = [], [], []
    for prov in provinces:
        names = sorted(set().union(*[set(T[(prov, t)]) for t in (1, 2, 3, 4)]))
        for n in names:
            if (prov, n) not in G:
                raise SystemExit(f"{prov} / {n}: not a PBS 2023 district")
            code, dname = G[(prov, n)]
            b1, b2, b3, b4 = (T[(prov, t)].get(n) for t in (1, 2, 3, 4))
            # ── PSIC: Tables 1 and 3, keyed on the PSIC code (the label where there is none)
            cells = collections.OrderedDict()

            def put(b, table):
                for r in b["cats"] + [dict(u, desc="Others", _unl=True) for u in b["unlabelled"]]:
                    pc = psic_code(r["code"])
                    notes = []
                    if pc in PSIC_BY_CODE:
                        sec, codes, label = PSIC_BY_CODE[pc]
                        if not r["desc"].lower().startswith(label.lower()[:12]):
                            notes.append(f"Table {table} prints the label '{r['desc']}' beside PSIC "
                                         f"code {r['code']}; the code is followed")
                    elif pc is None:
                        sec, codes, label = None, None, "Others"
                        if r.get("_unl"):
                            notes.append(f"Table {table} prints this row without a label; read as Others")
                    else:
                        raise SystemExit(f"{b['file']} row {r['row']}: PSIC code {r['code']!r}")
                    c = cells.setdefault(sec, {"sec": sec, "codes": codes, "label": label, "notes": []})
                    if table in c:
                        raise SystemExit(f"{b['file']} {n}: section {sec} twice")
                    c[table] = r["vals"]
                    c["notes"] += notes
            if b1: put(b1, 1)
            if b3: put(b3, 3)
            for sec, c in sorted(cells.items(), key=lambda kv: PSIC_ORDER.get(kv[0], 99)):
                v1, v3 = c.get(1, {}), c.get(3, {})
                psic_rows.append(dict(
                    province=prov, district_code=code, district=dname, psic_section=sec,
                    psic_codes=c["codes"], activity=c["label"],
                    establishments=v1.get("no of establishments"), workforce=v1.get("workforce"),
                    establishments_under_10=v3.get("less than 10"),
                    establishments_10_plus=v3.get("10 and above"),
                    note="; ".join(c["notes"]) or None))
            # ── unit type: Tables 2 and 4, keyed on PBS's unit-type code
            ucells = collections.OrderedDict()
            for b, table in ((b2, 2), (b4, 4)):
                if not b:
                    continue
                for r in b["cats"]:
                    uc = int(r["code"])
                    if uc not in UNIT:
                        raise SystemExit(f"{b['file']} row {r['row']}: unit type {uc}")
                    c = ucells.setdefault(uc, {})
                    if table in c:
                        raise SystemExit(f"{b['file']} {n}: unit type {uc} twice")
                    c[table] = r["vals"]
            for uc in sorted(ucells):
                v2, v4 = ucells[uc].get(2, {}), ucells[uc].get(4, {})
                unit_rows.append(dict(
                    province=prov, district_code=code, district=dname, unit_type_code=uc,
                    unit_type=UNIT[uc], establishments=v2.get("no of establishments"),
                    workforce=v2.get("workforce"), establishments_under_10=v4.get("less than 10"),
                    establishments_10_plus=v4.get("10 and above")))
            # ── district totals as PBS prints them in each table
            t = lambda b, k: None if b is None else b["total"]["vals"].get(k)
            e1, w1, e2, w2 = t(b1, "no of establishments"), t(b1, "workforce"), t(b2, "no of establishments"), t(b2, "workforce")
            u3, p3, u4, p4 = t(b3, "less than 10"), t(b3, "10 and above"), t(b4, "less than 10"), t(b4, "10 and above")
            ests = [x for x in (e1, e2, None if u3 is None else u3 + p3, None if u4 is None else u4 + p4) if x is not None]
            wfs = [x for x in (w1, w2) if x is not None]
            dist_rows.append(dict(
                province=prov, district_code=code, district=dname,
                establishments=e1, workforce=w1,
                establishments_table2=e2, workforce_table2=w2,
                under_10_table3=u3, ten_plus_table3=p3, under_10_table4=u4, ten_plus_table4=p4,
                tables_agree=(len(set(ests)) == 1 and len(set(wfs)) == 1),
                establishments_gap=int(max(ests) - min(ests)), workforce_gap=int(max(wfs) - min(wfs)),
                workers_per_establishment=round(w1 / e1, 3) if e1 else None,
                share_10_plus_pct=round(100 * p4 / (u4 + p4), 3) if u4 is not None and (u4 + p4) else None))

    out = Path(a.out)
    con = duckdb.connect()
    ints = {"econ_census_2023_psic": ["establishments", "workforce", "establishments_under_10", "establishments_10_plus"],
            "econ_census_2023_unit_type": ["unit_type_code", "establishments", "workforce", "establishments_under_10", "establishments_10_plus"],
            "econ_census_2023_district": ["establishments", "workforce", "establishments_table2", "workforce_table2",
                                          "under_10_table3", "ten_plus_table3", "under_10_table4", "ten_plus_table4",
                                          "establishments_gap", "workforce_gap"]}
    for name, rows in (("econ_census_2023_psic", psic_rows), ("econ_census_2023_unit_type", unit_rows),
                       ("econ_census_2023_district", dist_rows)):
        df = pd.DataFrame(rows)
        for c in df.columns:
            if df[c].isna().all():
                df[c] = df[c].astype("object")
        con.register("df", df)
        sel = ", ".join(f"CAST({c} AS BIGINT) AS {c}" if c in ints[name] else c for c in df.columns)
        tmp = Path(os.environ.get("TMPDIR", "/tmp")) / f"{name}.parquet"
        con.execute(f"COPY (SELECT {sel} FROM df ORDER BY province, district_code, "
                    f"{'psic_section NULLS LAST' if 'psic' in name else 'unit_type_code' if 'unit' in name else 'district'}) "
                    f"TO '{tmp}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        con.unregister("df")
        (out / f"{name}.parquet").write_bytes(tmp.read_bytes())
        print(f"{name}: {len(rows):,} rows")
    return 0


if __name__ == "__main__":
    main()
