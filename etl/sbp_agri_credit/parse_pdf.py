"""Parse SBP district-wise agriculture credit PDFs (2007 onwards) into a long table.

Usage: python3 parse_pdf.py <district_detail dir> <derived dir>
Needs pdftotext (poppler). Three layouts, told apart by the number of value columns per row:
  L4 (FY08-FY09 H1, Jul-Dec 2016): borrowers, disb_amount, recovered, outstanding
  L8 (Jul 2008 - Jun 2016):        borrowers, disb_amount, recovery principal/mark-up/total, outstanding principal/mark-up/total
  L5 (Jun 2017 onwards):           disb_borrowers, disb_amount, recovery_principal, outst_borrowers, outst_principal
Amounts are Rs million as printed; "-" is read as zero; values are kept as published.
"""
import sys, os, re, glob, csv, gzip, subprocess

LAYOUT = {4: ["borrowers", "disb_amount", "recovered", "outstanding"],
          8: ["borrowers", "disb_amount", "recovery_principal", "recovery_markup", "recovery_total",
              "outst_principal", "outst_markup", "outst_total"],
          5: ["disb_borrowers", "disb_amount", "recovery_principal", "outst_borrowers", "outst_principal"]}
FARM = ["subsistence", "economic", "above_economic", "total"]
NONFARM = ["small_farm", "large_farm", "total"]
PROV = [(r"^punjab", "Punjab"), (r"^sindh", "Sindh"),
        (r"^(khyber|kpk|k\.p\.k|nwfp|n\.w\.f\.p|kp\b)", "Khyber Pakhtunkhwa"),
        (r"^bal[ou]chistan", "Balochistan"), (r"^(azad|ajk|a\.j\.k|aj&k)", "Azad Kashmir"),
        (r"^(gilgit|northern areas|fana|gb\b)", "Gilgit-Baltistan")]
MONTHS = {"december": 12, "dec": 12, "june": 6, "jun": 6}
NUM = re.compile(r"^\(?-?[\d,]*\.?\d+\)?$")

def to_text(pdf, mode="-layout"):
    return subprocess.run(["pdftotext", mode, pdf, "-"], capture_output=True, text=True).stdout.splitlines()

def period(lines, fname):
    for ln in lines[:12]:
        u = ln.upper()
        if "CUMULATIVE" in u or "POSITION" in u:
            m = re.findall(r"(DEC(?:EMBER)?|JUNE?)\b[\s,\-']*(\d{4}|\d{2})\b", u)
            if m:
                mon, yr = m[-1]; yr = int(yr); yr = yr + 2000 if yr < 100 else yr
                mo = MONTHS[mon.lower()]
                end = f"{yr}-12-31" if mo == 12 else f"{yr}-06-30"
                fy = yr + 1 if mo == 12 else yr
                return dict(period_end=end, fiscal_year=f"FY{fy % 100:02d}", months=6 if mo == 12 else 12, header=" ".join(ln.split()))
    for ln in lines[:12]:
        m = re.search(r"JULY\s*-\s*JUNE\s*\(FY\s*(\d{2})\)", ln.upper())
        if m:
            yr = 2000 + int(m.group(1))
            return dict(period_end=f"{yr}-06-30", fiscal_year=f"FY{yr % 100:02d}", months=12, header=" ".join(ln.split()))
    raise ValueError(f"{fname}: no period line found")

def prov_of(text):
    t = re.split(r"\s{2,}", re.sub(r"\(.*", "", text).strip())[0].lower()
    if len(t) > 40: return None
    for pat, name in PROV:
        if re.match(pat, t): return name
    return None

def kind_of(name):
    n = name.lower().strip()
    if re.match(r"^(all pakistan|pakistan|total pakistan)", n): return "national"
    if n.startswith("all "): return "province_all"
    if re.match(r"^(sub[\s\-]*total|fata$|frontier regions ?combined)", n): return "sub_total"          # KP: settled districts, FATA, Frontier Regions
    if re.match(r"^(grand\s+)?total", n): return "province_banks"    # "Grand Total" closes the KP block
    if "mfi" in n: return "province_mfi"
    return "district"

TOK = re.compile(r"\(?-?[\d,]*\.?\d+\)?|-+")
# Files whose printed period line is wrong (checked against the Excel release of the same period).
PERIOD_OVERRIDE = {"DWS-Jul-Dec-2017.pdf": ("2017-12-31", "FY18", 6)}

def split_row(ln):
    """Return (name, [(value, right_edge), ...]) for a data line, else None."""
    if not re.match(r"^\s*[A-Za-z]", ln): return None
    for m in re.finditer(r"(?<=[A-Za-z\.\)])\s*(?=(?:\(?-?[\d,]*\.?\d+\)?|-+)(?:\s|$))", ln):
        rest = ln[m.end():]
        if re.sub(TOK, "", rest).strip(): continue
        name = " ".join(ln[:m.start()].split())
        if not re.match(r"^[A-Z][A-Za-z\.\s\(\)&/\-']*$", name) or len(re.sub(r"[^A-Za-z]", "", name)) < 3: return None
        vals = []
        for t in TOK.finditer(rest):
            x = t.group()
            if re.match(r"^-+$", x): v = 0.0
            else:
                neg = x.startswith("("); v = float(x.strip("()").replace(",", "")); v = -v if neg else v
            vals.append((v, m.end() + t.end()))
        return name, vals
    return None

def flush(block, sector, per, fname, out, log):
    if not block: return
    classes = FARM if sector == "farm" else NONFARM
    counts = {}
    for r in block: counts[len(r[2])] = counts.get(len(r[2]), 0) + 1
    n = max(counts, key=counts.get)
    if n / len(classes) not in (4, 5, 8):
        for r in block: log.append((fname, r[0], sector, r[3], r[1], len(r[2]), "block layout not recognised"))
        return
    meas = LAYOUT[int(n / len(classes))]
    full = [r for r in block if len(r[2]) == n]
    edges = [sorted(r[2][j][1] for r in full)[len(full) // 2] for j in range(n)]
    for line, name, vals, prov, kind in block:
        if len(vals) == n: v = [x[0] for x in vals]; how = ""
        else:
            v = [None] * n; ok = True
            for val, edge in vals:
                j = min(range(n), key=lambda k: abs(edges[k] - edge))
                if abs(edges[j] - edge) > 4 or v[j] is not None: ok = False; break
                v[j] = val
            if not ok or len(vals) < 2:
                log.append((fname, line, sector, prov, name, len(vals), "could not place values")); continue
            how = "blank cells placed by position"
            log.append((fname, line, sector, prov, name, len(vals), how))
        for ci, cl in enumerate(classes):
            for mi, me in enumerate(meas):
                out.append(dict(period_end=per["period_end"], fiscal_year=per["fiscal_year"], months=per["months"],
                                province="Pakistan" if kind == "national" else prov, row_kind=kind, name=name, sector=sector,
                                holding_class=cl, measure=me, value=v[ci * len(meas) + mi], layout=f"L{len(meas)}",
                                source_file=fname, source_row=line))

def parse_mode(pdf, log, mode):
    fname = os.path.basename(pdf); lines = to_text(pdf, mode); per = period(to_text(pdf), fname)
    if fname in PERIOD_OVERRIDE:
        e, fy, mo = PERIOD_OVERRIDE[fname]; per.update(period_end=e, fiscal_year=fy, months=mo)
    out, sector, prov, block, national_seen, mfi_seen = [], None, None, [], set(), None
    for i, ln in enumerate(lines):
        u = ln.upper()
        if "CONSOLIDATED DISTRICT" in u or "FOR NON FARM" in u or "FOR FARM SECTOR" in u:
            flush(block, sector, per, fname, out, log); block = []; mfi_seen = None
            if "NON FARM" in u or "NON-FARM" in u: sector = "non_farm"
            elif "FARM SECTOR" in u: sector = "farm"
            continue
        r = split_row(ln)
        if not r or len(r[1]) < 4:
            stripped = ln.strip()
            if stripped and not re.search(r"\d", re.sub(r"\(.*", "", stripped)):
                p = prov_of(stripped)
                if p: prov = p
            continue
        if sector is None: continue
        name, vals = r
        if re.match(r"^(name of|district|no\.? of|amount|borrower)", name.lower()) or len(vals) < 2: continue
        kind = kind_of(name)
        if kind == "national":
            if sector in national_seen: continue
            national_seen.add(sector)
        if kind == "province_mfi": mfi_seen = prov
        elif kind == "province_banks" and mfi_seen == prov: kind = "province_all"   # total printed after the MFI row
        block.append((i + 1, name, vals, prov, kind))
    flush(block, sector, per, fname, out, log)
    return per, out

def parse(pdf, log):
    """Layout text first; rows the layout text garbles (overprinted lines) are taken from the raw text order.

    In raw order the headers are not reliable, so the sector comes from the number of values on the row and the
    province from the last neighbouring row that the layout pass already placed."""
    per, out = parse_mode(pdf, log, "-layout")
    fname = os.path.basename(pdf)
    lay = {}; where = {}
    for r in out:
        lay.setdefault(r["sector"], int(r["layout"][1]))
        where.setdefault((r["sector"], r["name"].lower()), set()).add(r["province"])
    ctx, add = {}, []
    for i, ln in enumerate(to_text(pdf, "-raw")):
        r = split_row(ln)
        if not r: continue
        name, vals = r; n = len(vals)
        sector = next((sec for sec, m in lay.items() if n == m * (4 if sec == "farm" else 3)), None)
        if sector is None: continue
        key = (sector, name.lower())
        if key in where:
            if len(where[key]) == 1: ctx[sector] = next(iter(where[key]))
            continue
        kind = kind_of(name)
        if kind not in ("district", "sub_total") or sector not in ctx: continue
        where[key] = {ctx[sector]}
        classes = FARM if sector == "farm" else NONFARM; meas = LAYOUT[lay[sector]]
        log.append((fname, i + 1, sector, ctx[sector], name, n, "row taken from raw text order"))
        for ci, cl in enumerate(classes):
            for mi, me in enumerate(meas):
                add.append(dict(period_end=per["period_end"], fiscal_year=per["fiscal_year"], months=per["months"],
                                province=ctx[sector], row_kind=kind, name=name, sector=sector, holding_class=cl, measure=me,
                                value=vals[ci * len(meas) + mi][0], layout=f"L{len(meas)}", source_file=fname, source_row=-(i + 1)))
    return per, out + add

if __name__ == "__main__":
    src, dst = sys.argv[1], sys.argv[2]; allrows, log, seen = [], [], {}
    for f in sorted(glob.glob(os.path.join(src, "*.pdf"))):
        per, rows = parse(f, log); b = os.path.basename(f)
        nd = len({(r["province"], r["name"]) for r in rows if r["row_kind"] == "district"})
        lay = sorted({r["layout"] for r in rows})
        print(f"{b:34s} {per['period_end']} {len(rows):6d} cells {nd:4d} district names {lay}")
        allrows += rows
    with gzip.open(os.path.join(dst, "agri_credit_district_long_pdf.csv.gz"), "wt", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(allrows[0].keys())); w.writeheader(); w.writerows(allrows)
    with open(os.path.join(dst, "parse_log_pdf.csv"), "w", newline="") as fh:
        w = csv.writer(fh); w.writerow(["file", "line", "sector", "province", "name", "n_values", "issue"]); w.writerows(log)
    print(len(allrows), "cells;", len(log), "rows logged as unparsed")
