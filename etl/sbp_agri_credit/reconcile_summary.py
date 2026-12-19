"""Reconcile the district parse against SBP's own province summaries.

Usage: python3 reconcile_summary.py <province_summary dir> <derived dir>
SBP publishes a one-page "Province Wise - Summary" beside every district release. Each province row there
should equal that province's total in the district file (bank total plus the MFI row where one is printed),
cell by cell: holding class x measure. Writes reconcile_summary.csv (one row per cell compared) and prints
the failures. The summaries are read with the same row reader as the district PDFs.
"""
import sys, os, re, glob, csv
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from parse_pdf import split_row, period, to_text, LAYOUT, FARM, NONFARM

PROV = [(r"^punjab", "Punjab"), (r"^sindh", "Sindh"), (r"^(khyber|kpk|nwfp|n\.w\.f\.p)", "Khyber Pakhtunkhwa"),
        (r"^b[a]?l[ou]chistan", "Balochistan"), (r"^(azad|ajk)", "Azad Kashmir"),
        (r"^(gilgit|northern areas)", "Gilgit-Baltistan"), (r"^all pakistan", "Pakistan")]
# Summary files whose printed period line is wrong or which are not a summary at all.
SKIP = {}

def prov(name):
    n = name.lower().strip()
    return next((p for pat, p in PROV if re.match(pat, n)), None)

def read(pdf, mode):
    out, block = {}, None
    for ln in to_text(pdf, mode):
        u = " ".join(ln.upper().split())
        if re.match(r"^NON[\s\-]*FARM SECTOR", u): block = "non_farm"; continue
        if re.match(r"^FARM SECTOR", u): block = "farm"; continue
        if re.match(r"^TOTAL\b", u) and not re.search(r"\d", u): block = "total"; continue
        r = split_row(ln)
        if not r or block not in ("farm", "non_farm"): continue
        p = prov(r[0]); classes = FARM if block == "farm" else NONFARM
        n = len(r[1]) / len(classes)
        if p is None or n not in (4, 5, 8): continue
        out.setdefault((block, p), (int(n), [v for v, _ in r[1]]))
    return out

def main(src, dst):
    lng = pd.read_csv(os.path.join(dst, "agri_credit_district_long.csv.gz"))
    c = lng[lng.holding_class != "total"]
    k = ["period_end", "province", "sector", "holding_class", "measure"]
    g = lambda kind: c[c.row_kind == kind].groupby(k).value.sum(min_count=1)
    allp, bank, mfi, nat = g("province_all"), g("province_banks"), g("province_mfi"), g("national")
    dsum = c[c.row_kind == "district"].groupby(k).value.sum(min_count=1)
    # a province's total as the district file prints it; where that row is garbled, its districts (plus MFIs)
    printed = allp.combine_first(bank.add(mfi, fill_value=0).reindex(bank.index))
    ptot = printed.combine_first(dsum.add(mfi, fill_value=0).reindex(dsum.index))
    nsum = ptot.groupby(["period_end", "sector", "holding_class", "measure"]).sum(min_count=1)
    nsum.index = pd.MultiIndex.from_tuples([(a, "Pakistan", b2, c2, d) for a, b2, c2, d in nsum.index], names=k)
    target = pd.concat([ptot, nat.combine_first(nsum)]).to_dict()
    basis = pd.concat([pd.Series("printed total", index=printed.index),
                       pd.Series("sum of districts", index=ptot.index.difference(printed.index)),
                       pd.Series("printed total", index=nat.index),
                       pd.Series("sum of provinces", index=nsum.index.difference(nat.index))]).to_dict()
    dist = dsum.to_dict()
    rows, seen = [], {}
    for f in sorted(glob.glob(os.path.join(src, "*.pdf"))):
        b = os.path.basename(f)
        txt = to_text(f)
        if not any("SUMMARY" in ln.upper() for ln in txt[:6]):
            print(f"  {b}: not a province summary (SBP posted another file under this link); skipped"); continue
        # the 2009-10 summaries spell it "CUMMULATIVE POSTION"; give the period reader the word it looks for
        per = period([re.sub(r"CUMM?ULATIVE POSI?TION", "CUMULATIVE POSITION", ln.upper()) for ln in txt], b)
        pe = per["period_end"]
        lay, raw = read(f, "-layout"), read(f, "-raw")
        cells = {**raw, **lay}
        if pe in seen:
            print(f"  {b}: carries the same period as {seen[pe]} ({pe}); skipped as a duplicate"); continue
        seen[pe] = b
        for (sector, p), (n, vals) in cells.items():
            classes = FARM if sector == "farm" else NONFARM; meas = LAYOUT[n]
            for ci, cl in enumerate(classes):
                if cl == "total": continue
                for mi, me in enumerate(meas):
                    key = (pe, p, sector, cl, me); t = target.get(key)
                    rows.append(dict(period_end=pe, province=p, sector=sector, holding_class=cl, measure=me,
                                     summary=vals[ci * n + mi], district_file_total=t,
                                     districts_sum=dist.get(key), compared_with=basis.get(key), summary_file=b,
                                     read_from="layout" if (sector, p) in lay else "raw"))
    r = pd.DataFrame(rows)
    r["diff"] = r.district_file_total - r.summary
    tol = 0.6 + 1e-5 * r.summary.abs()          # the summaries print one decimal from Dec 2016
    r["status"] = "match"
    r.loc[r.district_file_total.isna(), "status"] = "not in district file"
    r.loc[r.district_file_total.notna() & (r["diff"].abs() > tol), "status"] = "differs"
    r.to_csv(os.path.join(dst, "reconcile_summary.csv"), index=False)
    print(r.period_end.nunique(), "periods;", len(r), "cells compared")
    print(r.status.value_counts().to_string())
    print(r.groupby("period_end").status.apply(lambda s: (s != "match").sum()).pipe(lambda s: s[s > 0]).to_string())
    return r

if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
