"""Reviewed corrections to trade_hs8, applied when the warehouse is built.

The PBS files behind trade_hs8 have four features that its parsers misread:

  re-imports and re-exports   Each text file from 2015-16 to 2020-21 has two
      sections: imports then re-imports, or exports then re-exports. Both were
      stored as plain imports or exports. Rows of the second section get the
      direction 're-import' or 're-export'. Its total line, stored as a country
      called 'G R A N D  T O T A L', is removed.
  separator lines             Lines of dashes were stored as countries with no
      values. They are removed.
  joined columns              In four import lines (apples 2016-17, LPG 2017-18)
      PBS prints two columns as one number, so the values moved one column.
  joined words                In the 2021-22 and 2023-24 import files the LNG
      total touches its unit, and in 2022-23 30 codes touch their description.
      The parser took a country line for the LNG total, and stored the 30
      products as countries of the code before them.

The evidence is in trade_corrections/: every row of the second sections, the
reviewed rows, the PBS grand totals and the hashes of the files. Run
trade_corrections/extract_sources.py to make it again from the PBS files.

The full build applies this to the source table. To correct the published table
without the desktop warehouse:

    python3 etl/build_web_warehouse.py --only trade_hs8

apply() is idempotent. check() compares the result with the PBS grand totals and
compares each commodity total with its country rows, and raises if they differ.
"""
from __future__ import annotations

import json
from pathlib import Path

import duckdb

EVIDENCE = Path(__file__).resolve().parent / "trade_corrections"
REFLOWS = EVIDENCE / "reflows.parquet"
REVIEWED = EVIDENCE / "2026-12-27.json"

COLUMNS = ("direction", "fiscal_year", "hs8", "commodity", "country", "unit",
           "month_qty", "month_value_kpkr", "fy_qty", "fy_value_kpkr")
VALUES = COLUMNS[6:]
GRAND_TOTAL = "G R A N D  T O T A L"
NOTES = (
    "Values are THOUSAND rupees. fy_* are full fiscal-year (Jul–Jun) cumulative figures; "
    "month_* are June alone. country IS NULL marks the commodity total row — country rows "
    "sum to it, so filter one or the other or you will double-count. Re-imports and "
    "re-exports have their own direction, because PBS lists them apart from imports and "
    "exports; the table has them for 2015-16 to 2020-21. Imports for 2020-21 to 2024-25 are "
    "from before the PBS revision of August 2026: do not divide them by Trade Pulse totals "
    "(trade_by_country, trade_reconciliation). Years missing here exist only as PDFs "
    "upstream (see file_catalog).")
DIRECTION = "'import', 'export', 're-import' or 're-export'"
ORDER = "direction, fiscal_year, hs8, country NULLS FIRST, fy_value_kpkr"

# PBS rounds each line to a thousand rupees, so sums of lines drift from its totals.
TOTAL_TOLERANCE_KPKR = 20_000
CODE_TOLERANCE_KPKR = 1_000


def apply(con, source: str, table: str = "trade_hs8_corrected") -> str:
    """Create `table` from `source` (a table name or a quoted Parquet path)."""
    reviewed = json.loads(REVIEWED.read_text())["rows"]
    con.execute(f"""CREATE OR REPLACE TEMP TABLE {table} AS
        SELECT {', '.join(COLUMNS)} FROM {source}
        WHERE country IS NULL OR (country <> '{GRAND_TOTAL}' AND country NOT LIKE '-----%')""")

    # The nth copy of a row in the PBS second section marks the nth copy here.
    # Names are compared with single spaces, as the evidence was split on them.
    if not con.execute(f"SELECT count(*) FROM {table} WHERE direction LIKE 're-%'").fetchone()[0]:
        key = f"direction, fiscal_year, hs8, name, {', '.join(VALUES)}"
        match = " AND ".join(f"a.{c} IS NOT DISTINCT FROM b.{c}" for c in key.split(", ") + ["n"])
        con.execute(f"""CREATE OR REPLACE TEMP TABLE {table}_reflow AS
            WITH a AS (SELECT rid, {key}, row_number() OVER (PARTITION BY {key} ORDER BY rid) AS n
                       FROM (SELECT rowid AS rid, *, regexp_replace(trim(country), ' +', ' ', 'g') AS name
                             FROM {table})),
                 b AS (SELECT {key}, row_number() OVER (PARTITION BY {key}) AS n
                       FROM (SELECT *, country AS name FROM '{REFLOWS.as_posix()}'))
            SELECT a.rid FROM a JOIN b ON {match}""")
        found = con.execute(f"SELECT count(*) FROM {table}_reflow").fetchone()[0]
        expected = con.execute(f"SELECT count(*) FROM '{REFLOWS.as_posix()}'").fetchone()[0]
        if found != expected:
            raise ValueError(f"trade_hs8: {found:,} of {expected:,} re-import and re-export rows found")
        con.execute(f"UPDATE {table} SET direction = 're-' || direction "
                    f"WHERE rowid IN (SELECT rid FROM {table}_reflow)")

    blocks = {}
    for row in reviewed:
        where = (row["direction"], row["fiscal_year"], row["hs8"])
        if row["reason"] == "joined-columns":
            n = con.execute(
                f"UPDATE {table} SET {', '.join(f'{c} = ?' for c in VALUES)} WHERE direction = ? "
                "AND fiscal_year = ? AND hs8 = ? AND country IS NOT DISTINCT FROM ?",
                [row[c] for c in VALUES] + [*where, row["country"]]).fetchone()[0]
            if n != 1:
                raise ValueError(f"trade_hs8: {n} rows for {where}, {row['country']}")
        else:
            blocks.setdefault(where, []).append(row)
    for where, rows in blocks.items():
        con.execute(f"DELETE FROM {table} WHERE direction = ? AND fiscal_year = ? AND hs8 = ?", where)
        con.executemany(f"INSERT INTO {table} VALUES ({', '.join('?' * len(COLUMNS))})",
                        [[row[c] for c in COLUMNS] for row in rows])
    check(con, table)
    return table


def check(con, table: str) -> dict:
    """Raise unless the table agrees with PBS and with itself; return the gaps."""
    printed = json.loads(REVIEWED.read_text())["pbs_totals_kpkr"]
    gaps, problems = {}, []
    for direction, year, totals, countries in con.execute(f"""
            SELECT direction, fiscal_year, sum(fy_value_kpkr) FILTER (country IS NULL),
                   sum(fy_value_kpkr) FILTER (country IS NOT NULL)
            FROM {table} GROUP BY ALL ORDER BY ALL""").fetchall():
        pbs = printed[f"{direction} {year}"]
        gaps[direction, year] = (totals - pbs, countries - pbs)
        if max(map(abs, gaps[direction, year])) > TOTAL_TOLERANCE_KPKR:
            problems.append(f"{direction} {year}: totals {totals - pbs:+,.0f}, "
                            f"country rows {countries - pbs:+,.0f} thousand rupees from PBS")
    for row in con.execute(f"""
            SELECT direction, fiscal_year, hs8, count(*) FILTER (country IS NULL) AS n,
                   coalesce(sum(fy_value_kpkr) FILTER (country IS NOT NULL), 0)
                   - coalesce(sum(fy_value_kpkr) FILTER (country IS NULL), 0) AS gap
            FROM {table} GROUP BY 1, 2, 3 HAVING n <> 1 OR abs(gap) > {CODE_TOLERANCE_KPKR}
            ORDER BY abs(gap) DESC LIMIT 20""").fetchall():
        problems.append("{} {} {}: {} total rows, country rows {:+,.0f} thousand rupees from the total".format(*row))
    if problems:
        raise ValueError("trade_hs8 does not reconcile:\n  " + "\n  ".join(problems))
    return gaps


def update_warehouse(out: Path) -> None:
    """Correct the published table in place and refresh its catalogue entry.

    For a checkout without the desktop warehouse. A full build calls apply().
    """
    import hashlib
    from datetime import date

    from build_web_warehouse import PQ

    con = duckdb.connect()
    target = out / "trade_hs8.parquet"
    apply(con, f"'{target.as_posix()}'")
    temporary = target.with_suffix(".parquet.tmp")
    con.execute(f"COPY (SELECT * FROM trade_hs8_corrected ORDER BY {ORDER}) TO '{temporary.as_posix()}' {PQ}")
    temporary.replace(target)

    catalog = json.loads((out / "catalog.json").read_text())
    entry = next(t for t in catalog["tables"] if t["name"] == "trade_hs8")
    entry.update(bytes=target.stat().st_size, notes=NOTES,
                 rows=con.execute(f"SELECT count(*) FROM '{target.as_posix()}'").fetchone()[0])
    next(c for c in entry["columns"] if c["name"] == "direction")["description"] = DIRECTION
    # The file name does not change, so the page needs a new cache key for it.
    digest = hashlib.sha256(target.read_bytes()).hexdigest()[:12]
    catalog["revision"] = f"{date.today().isoformat()}-trade-{digest}"
    samples = json.loads((out / "catalog_samples.json").read_text())
    samples["trade_hs8"] = [[None if v is None else str(v)[:80] for v in row] for row in
                            con.execute(f"SELECT * FROM '{target.as_posix()}' LIMIT 5").fetchall()]
    (out / "catalog.json").write_text(json.dumps(catalog, indent=1, ensure_ascii=False))
    (out / "catalog_samples.json").write_text(json.dumps(samples, ensure_ascii=False, separators=(",", ":")))
    print(f"trade_hs8: {entry['rows']:,} rows, {entry['bytes'] / 1e6:.2f} MB")
