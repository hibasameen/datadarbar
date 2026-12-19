"""Combine the Excel and PDF parses into one long table and run the additive checks.

Usage: python3 build_long.py <derived dir>
Excel is used where SBP published it (ten periods, full precision); PDF text for the other periods.
Writes agri_credit_district_long.csv.gz and checks.csv.
"""
import sys, os
import pandas as pd

d = sys.argv[1]
x = pd.read_csv(os.path.join(d, "agri_credit_district_long_excel.csv.gz"))
p = pd.read_csv(os.path.join(d, "agri_credit_district_long_pdf.csv.gz"))
x["layout"] = "L5"; x["source_format"] = "xls"; p["source_format"] = "pdf"
x.loc[x.row_kind == "national", "province"] = "Pakistan"
p = p[~p.period_end.isin(x.period_end.unique())]
a = pd.concat([x, p], ignore_index=True).sort_values(["period_end", "sector", "province", "source_row"])
a["name"] = a["name"].str.strip()
a.to_csv(os.path.join(d, "agri_credit_district_long.csv.gz"), index=False)

c = a[a.holding_class != "total"]
rows = []
def cmp(left, right, label):
    j = pd.concat([left, right], axis=1, keys=["parts", "published"]).dropna()
    j["diff"] = j.parts - j.published
    j["ok"] = j["diff"].abs() <= 1.0 + 1e-5 * j.published.abs()
    j["check"] = label
    rows.append(j.reset_index())
k = ["period_end", "province", "sector", "measure"]
dist = c[c.row_kind == "district"].groupby(k).value.sum()
bank = c[c.row_kind == "province_banks"].groupby(k).value.sum()
mfi = c[c.row_kind == "province_mfi"].groupby(k).value.sum()
allp = c[c.row_kind == "province_all"].groupby(k).value.sum()
cmp(dist, bank, "districts = province bank total")
cmp(bank.add(mfi, fill_value=0).reindex(bank.index), allp, "bank total + MFIs = all province")
nobank = allp.index.difference(bank.index)
cmp(dist.add(mfi, fill_value=0).reindex(nobank), allp.reindex(nobank), "districts + MFIs = all province (no bank total printed)")
sub = c[c.row_kind == "sub_total"].groupby(k).value.sum()
cmp(sub, bank, "KP sub-totals = KP total")
nk = ["period_end", "sector", "measure"]
prov_total = allp.combine_first(bank.add(mfi, fill_value=0).reindex(bank.index))
nat = c[c.row_kind == "national"].groupby(nk).value.sum()
cmp(prov_total.groupby(nk).sum(), nat, "provinces = national")
out = pd.concat(rows, ignore_index=True)
out.to_csv(os.path.join(d, "checks.csv"), index=False)
s = out.groupby(["check"]).ok.agg(["size", "sum"]); s["fail"] = s["size"] - s["sum"]
print(a.period_end.nunique(), "periods;", len(a), "cells")
print(s.to_string())
f = out[~out.ok]
print(f.groupby(["check", "period_end"]).size().to_string())
