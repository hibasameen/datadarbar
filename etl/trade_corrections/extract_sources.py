"""Read the PBS files behind trade_hs8 and write the correction evidence.

    python3 etl/trade_corrections/extract_sources.py --pbs <dir>

<dir> holds the PBS files named in SOURCES, as downloaded. pdftotext (poppler)
must be on the path. Writes, beside this file:

  reflows.parquet    every row of the re-imports and re-exports sections
  2026-12-27.json    the reviewed rows, the PBS grand totals and the file hashes

The build does not run this. It reads the two files above.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
BASE = "https://www.pbs.gov.pk/wp-content/uploads/2020/07/"
TEXT = {
    ("import", "2015-16"): "IMPORTS-BY-COMMODITIES-AND-COUNTRIES-2015-2016.txt",
    ("import", "2016-17"): "IMPORTS-BY-COMMODITIES-AND-COUNTRIES-PAKISTAN-2016-2017.txt",
    ("import", "2017-18"): "IMPORTS-BY-COMMODITIES-AND-COUNTRIES-2017-2018.txt",
    ("import", "2020-21"): "IMPORT-BY-COMMODITIES-AND-COUNTRIES-2020-21.txt",
    ("export", "2015-16"): "EXPORTS-BY-COMMODITIES-AND-COUNTRIES-2015-2016-1.txt",
    ("export", "2016-17"): "EXPORTS-BY-COMMODITIES-AND-COUNTRIES-PAKISTAN-2016-2017-2.txt",
    ("export", "2018-19"): "EXPORTS-BY-COMMODITIES-AND-COUNTRIES-2018-2019-1.txt",
    ("export", "2019-20"): "EXPORTS-BY-COMMODITIES-AND-COUNTRIES-2019-2020-1.txt",
    ("export", "2020-21"): "EXPORT-BY-COMMODITIES-AND-COUNTRIES-2020-21-1.txt",
}
PDF = {
    ("import", "2021-22"): "D-10_Import-06-2022.pdf",
    ("import", "2022-23"): "D-10_Import-06-2023.pdf",
    ("import", "2023-24"): "D-10_Import0624.pdf",
    ("export", "2021-22"): "D-10_Export-06-2022.pdf",
    ("export", "2022-23"): "D-10_Export-06-2023.pdf",
    ("export", "2023-24"): "D-10_Export0624.pdf",
}
# Printed in the June 2025 workbooks, D-10_Import-0625-1.xlsx and D-10_Export-0625.xlsx, row 5.
WORKBOOK_TOTALS = {("import", "2024-25"): 16306752747.119, ("export", "2024-25"): 8947880500.3}

# "--" is nothing, ".." is less than half the unit. trade_hs8 stores both as NULL.
NUMBER = re.compile(r"\d+|--|\.\.")
COLUMNS = ("month_qty", "month_value_kpkr", "fy_qty", "fy_value_kpkr")

# In four lines PBS prints the June value and the full-year quantity as one
# number, with stray digits between them: 1494925 10 495327282.
JOINED = {
    ("import", "2016-17", "08081000", None): (3344483, 141848, 79350499, 3688963),
    ("import", "2016-17", "08081000", "Afghanistan"): (461891, 22204, 50218556, 2379453),
    ("import", "2017-18", "27111910", None): (22482691, 1494925, 495327282, 29472449),
    ("import", "2017-18", "27111910", "Iran ( Islamic R.)"): (12157349, 789268, 147571180, 8331263),
}


def value(token):
    return None if token in ("--", "..", "-") else float(token.replace(",", ""))


def read_text(path):
    """(section, hs8, country, four values, line number); country None is a total."""
    section, hs8, rows, totals = 0, None, [], []
    for n, line in enumerate(path.read_text(encoding="latin-1").splitlines(), 1):
        if re.match(r"\s+G R A N D +T O T A L", line):
            section += 1
            totals.append(int(line.split()[-3]))
            continue
        product = re.match(r"(\d{8})(?=\D)", line)
        if product:
            hs8, rest = product[1], line[8:]
        elif section and hs8 and re.match(r" {10,}[^\s\d]", line):
            rest = line
        else:
            continue
        words, numbers = rest.split(), []
        while words and len(numbers) < 8 and NUMBER.fullmatch(words[-1]):
            numbers.insert(0, words.pop())
        if len(numbers) == 8:
            country = None if product else " ".join(words)
            rows.append((section, hs8, country, [value(x) for x in numbers[:4]], n))
    return rows, totals


def read_pdf(path):
    """The current-year columns of a D-10 PDF, and its grand total."""
    text = subprocess.run(["pdftotext", "-layout", str(path), "-"], check=True,
                          capture_output=True, text=True).stdout
    grand = int(re.search(r"GRAND TOTAL\s+[\d,]+\s+([\d,]+)", text)[1].replace(",", ""))
    rows, hs8 = [], None
    for line in text.replace("\f", "\n").splitlines():
        # The unit can touch the quantity (MMBTU53,837,660) and, in 2022-23,
        # the code can touch the description (870431403-WHEELER).
        numbers = re.search(r"((?:(?:\s|(?<=[A-Z]))+(?:\d{1,3}(?:,\d{3})*|-)){8})\s*$", line)
        if not numbers:
            continue
        head = line[:numbers.start()].rstrip()
        vals = [value(x) for x in numbers[1].split()][:4]
        code = re.match(r"\s*(\d{8})\s*(.*)$", head) or re.match(r"\s*(\d{7})(?=\D)\s*(.*)$", head)
        if code:
            hs8 = code[1].zfill(8)
            name = code[2].strip()
            unit = re.search(r"\s+(MMBTU|[A-Z]{2,4})$", name)
            rows.append((hs8, None, name[:unit.start()].strip() if unit else name, unit[1] if unit else "", vals))
        elif hs8 and head.strip():
            rows.append((hs8, head.strip(), None, "", vals))
    return rows, grand


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--pbs", type=Path, required=True)
    parser.add_argument("--out", type=Path, default=HERE)
    args = parser.parse_args()
    import duckdb

    totals, hashes, reflows = {}, {}, []
    for (direction, year), name in TEXT.items():
        path = args.pbs / name
        hashes[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        rows, printed = read_text(path)
        totals[f"{direction} {year}"], totals[f"re-{direction} {year}"] = printed
        reflows += [(direction, year, h, c, *v, n) for s, h, c, v, n in rows if s == 2]

    reviewed = [dict(direction=d, fiscal_year=y, hs8=h, country=c, reason="joined-columns",
                     **dict(zip(COLUMNS, map(float, v)))) for (d, y, h, c), v in JOINED.items()]
    for (direction, year), name in PDF.items():
        path = args.pbs / name
        hashes[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        rows, grand = read_pdf(path)
        totals[f"{direction} {year}"] = grand
        if direction == "export":
            continue
        if year == "2022-23":
            wanted, previous = set(), None
            for hs8, country, name_, unit, vals in rows:
                if country is None:
                    if name_[:1].isdigit() or (hs8 == "19019090"):
                        wanted |= {hs8, previous}
                    previous = hs8
            reason = "code-touches-description"
        else:
            wanted, reason = {"27111100"}, "unit-touches-quantity"
        info = {}
        for hs8, country, name_, unit, vals in rows:
            if country is None:
                info[hs8] = name_
            if hs8 in wanted:
                reviewed.append(dict(direction=direction, fiscal_year=year, hs8=hs8, country=country,
                                     reason=reason, commodity=info[hs8], unit=unit, **dict(zip(COLUMNS, vals))))
    totals.update({f"{d} {y}": v for (d, y), v in WORKBOOK_TOTALS.items()})

    con = duckdb.connect()
    con.execute("CREATE TABLE r(direction VARCHAR, fiscal_year VARCHAR, hs8 VARCHAR, country VARCHAR, "
                "month_qty DOUBLE, month_value_kpkr DOUBLE, fy_qty DOUBLE, fy_value_kpkr DOUBLE, source_line INTEGER)")
    con.executemany("INSERT INTO r VALUES (?,?,?,?,?,?,?,?,?)", reflows)
    out = (args.out / "reflows.parquet").as_posix()
    con.execute(f"COPY (SELECT * FROM r ORDER BY direction, fiscal_year, source_line) TO '{out}' "
                "(FORMAT PARQUET, COMPRESSION ZSTD)")
    (args.out / "2026-12-27.json").write_text(json.dumps(
        {"source": BASE, "sha256": hashes, "pbs_totals_kpkr": dict(sorted(totals.items())), "rows": reviewed},
        indent=1, ensure_ascii=False) + "\n")
    print(f"{len(reflows):,} reflow rows, {len(reviewed):,} reviewed rows")


if __name__ == "__main__":
    main()
