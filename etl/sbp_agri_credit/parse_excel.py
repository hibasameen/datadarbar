"""Parse SBP district-wise agriculture credit Excel files (Jul-Dec 2017 onwards) into a long table.

Source: https://archive.sbp.org.pk/acd/district-Detail.asp (half-yearly, cumulative within the fiscal year).
Usage: python3 parse_excel.py <district_detail dir> <derived dir>
Amounts are Rs million; borrower figures are counts. Values are kept as published.
"""
import sys, os, re, glob, csv, gzip
import xlrd, openpyxl, warnings
warnings.filterwarnings("ignore")

MEASURES = ["disb_borrowers", "disb_amount", "recovery_principal", "outst_borrowers", "outst_principal"]
FARM = ["subsistence", "economic", "above_economic", "total"]
NONFARM = ["small_farm", "large_farm", "total"]
PROV = {"punjab": "Punjab", "sindh": "Sindh", "khyber pakhtunkhwa": "Khyber Pakhtunkhwa", "kpk": "Khyber Pakhtunkhwa",
        "khyber pakhtoonkhwa": "Khyber Pakhtunkhwa", "balochistan": "Balochistan", "baluchistan": "Balochistan",
        "azad kashmir": "Azad Kashmir", "azad jammu & kashmir": "Azad Kashmir", "ajk": "Azad Kashmir",
        "gilgit baltistan": "Gilgit-Baltistan", "gilgit-baltistan": "Gilgit-Baltistan"}

def load(path):
    if path.lower().endswith("x"):
        ws = openpyxl.load_workbook(path, data_only=True).worksheets[0]
        return [[("" if c is None else c) for c in r] for r in ws.iter_rows(values_only=True)]
    s = xlrd.open_workbook(path).sheet_by_index(0)
    return [s.row_values(i) for i in range(s.nrows)]

def txt(v):
    return re.sub(r"\s+", " ", str(v)).strip() if isinstance(v, str) else ""

def period_from(rows, fname):
    head = " ".join(txt(c) for r in rows[:4] for c in r)
    m = re.search(r"Jul[y]?[-_ ](Dec|Jun)[a-z]*[-_ ](\d{4})", fname, re.I)
    half, year = m.group(1).title(), int(m.group(2))
    end = f"{year}-12-31" if half == "Dec" else f"{year}-06-30"
    fy = year + 1 if half == "Dec" else year
    return dict(period_end=end, fiscal_year=f"FY{fy % 100:02d}", months=6 if half == "Dec" else 12, header_text=head[:200])

def row_kind(name):
    n = name.lower().strip()
    if n.startswith("all pakistan") or n == "pakistan": return "national"
    if n.startswith("all "): return "province_all"
    if n.startswith("total"): return "province_banks"
    if n.startswith("mfi"): return "province_mfi"
    return "district"

def parse(path):
    rows = load(path); fname = os.path.basename(path); per = period_from(rows, fname); out = []
    hdrs = [i for i, r in enumerate(rows) if txt(r[0]).lower().startswith("name of district")]
    for h in hdrs:
        line = " ".join(txt(c) for c in rows[h]).lower()
        sector = "farm" if "subsistence" in line else "non_farm" if "small farm" in line else None
        if sector is None: raise ValueError(f"{fname}: unknown block at row {h}: {line[:80]}")
        classes = FARM if sector == "farm" else NONFARM
        prov = None
        for k in range(h - 1, max(h - 5, -1), -1):
            t = txt(rows[k][0]).lower()
            if t in PROV: prov = PROV[t]; break
        if prov is None: raise ValueError(f"{fname}: no province above row {h}")
        cols = [j for j, c in enumerate(rows[h + 2]) if j > 0 and txt(c)]
        need = len(classes) * 5
        if len(cols) != need: raise ValueError(f"{fname}: {prov}/{sector} has {len(cols)} measure columns, expected {need}")
        i = h + 3
        if all(not isinstance(rows[i][c], (int, float)) or rows[i][c] == c - cols[0] + 1 or isinstance(rows[i][c], str) for c in cols[:10]) and not txt(rows[i][0]):
            i += 1  # the 1,2,3 ... column-number row
        while i < len(rows):
            name = txt(rows[i][0])
            if not name:
                if i + 1 < len(rows) and txt(rows[i + 1][0]) and not txt(rows[i + 1][0]).lower().startswith(("consolidated", "note")) \
                   and any(isinstance(rows[i + 1][c], (int, float)) for c in cols): i += 1; continue
                break
            if name.lower().startswith(("consolidated", "cumulative", "note", "name of district")): break
            kind = row_kind(name)
            for ci, cl in enumerate(classes):
                for mi, me in enumerate(MEASURES):
                    v = rows[i][cols[ci * 5 + mi]]
                    if isinstance(v, str):
                        s = v.replace(",", "").strip()
                        v = None if s in ("", "-", "--") else float(s)
                    out.append(dict(period_end=per["period_end"], fiscal_year=per["fiscal_year"], months=per["months"],
                                    province=prov, row_kind=kind, name=name, sector=sector, holding_class=cl,
                                    measure=me, value=v, source_file=fname, source_row=i + 1))
            if kind == "national": break
            i += 1
    return out

if __name__ == "__main__":
    src, dst = sys.argv[1], sys.argv[2]
    allrows = []
    for f in sorted(glob.glob(os.path.join(src, "*.xls*"))):
        try:
            r = parse(f); allrows += r; print(f"{os.path.basename(f):45s} {len(r):7d} cells")
        except Exception as e:
            print(f"{os.path.basename(f):45s} SKIPPED: {e}")
    with gzip.open(os.path.join(dst, "agri_credit_district_long_excel.csv.gz"), "wt", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(allrows[0].keys())); w.writeheader(); w.writerows(allrows)
    print(len(allrows), "cells written")
