#!/usr/bin/env python3
"""Wage rates, cement, fertiliser and CNG by city, from the second sheet of PBS's price annexures.

    python3 etl/city_prices/build_wages_materials.py [--raw DIR] [--out DIR]

Beside the basket behind the Sensitive Price Indicator (etl/city_prices/build.py), PBS prints
average monthly prices of some "non-index essential items": daily wages of building workers,
cement, CNG and fertilisers. The sheet is not in every annexure we hold. It is in six from 2019
(January, March to June and September; PDFs, 17 items) and in every one from July 2025 to
October 2026 except November 2025 and March 2026 (workbooks, 15 items). Writes

  city_wages_materials_monthly   one row per month, item and city

Every row is checked against PBS's own average, which was the simple mean of the cities in
2019 and is their geometric mean now: a number read into the wrong column would still pass,
so the PDFs are also checked for one number per column. Rows whose average does not
reproduce stop the build; none does.

An item keeps one id across the two periods only where PBS's specification is the same.
Needs duckdb, openpyxl and pdfplumber.
"""
import argparse
import csv
import math
import re
from pathlib import Path

import duckdb
import openpyxl
import pdfplumber

from build import PROVINCE

REPO = Path(__file__).resolve().parents[2]
CITIES = ['Islamabad', 'Rawalpindi', 'Gujranwala', 'Sialkot', 'Lahore', 'Faisalabad', 'Sargodha', 'Multan',
          'Bahawalpur', 'Karachi', 'Hyderabad', 'Sukkur', 'Larkana', 'Peshawar', 'Bannu', 'Quetta', 'Khuzdar']
MONTHS = {m: i + 1 for i, m in enumerate('January February March April May June July August September '
                                         'October November December'.split())}
# The sheet's serial number -> item id, for the 2019 PDFs and for the workbooks since July 2025.
OLD = {54: 'cement', 55: 'carpenter', 56: 'mason', 57: 'unskilled', 58: 'plumber', 59: 'electrician',
       60: 'cng-kg', 61: 'sona-urea', 62: 'kissan-urea', 63: 'can', 64: 'ssp-granular', 65: 'ssp-powder',
       66: 'tsp', 67: 'sop', 68: 'np', 69: 'dap', 70: 'npk'}
NEW = {52: 'cement', 53: 'painter', 54: 'mason', 55: 'unskilled', 56: 'plumber', 57: 'electrician', 58: 'cng',
       59: 'sona-urea', 60: 'other-urea', 61: 'can', 62: 'ssp-granular', 63: 'sop', 64: 'np', 65: 'dap', 66: 'npk'}
ITEMS = {
    'mason': ('Wages', 'Mason', 'day'), 'carpenter': ('Wages', 'Carpenter', 'day'),
    'painter': ('Wages', 'Painter', 'day'), 'plumber': ('Wages', 'Plumber', 'day'),
    'unskilled': ('Wages', 'Unskilled labourer', 'day'),
    'electrician': ('Wages', 'Electrician', 'wiring point'),
    'cement': ('Cement', 'Cement', '50 kg bag'),
    'sona-urea': ('Fertiliser', 'Urea, Sona', '50 kg bag'),
    'kissan-urea': ('Fertiliser', 'Urea, Kissan', '50 kg bag'),
    'other-urea': ('Fertiliser', 'Urea, other brands', '50 kg bag'),
    'can': ('Fertiliser', 'Calcium ammonium nitrate', '50 kg bag'),
    'ssp-granular': ('Fertiliser', 'Single super phosphate', '50 kg bag'),
    'ssp-powder': ('Fertiliser', 'Single super phosphate, powder 18%', '50 kg bag'),
    'tsp': ('Fertiliser', 'Triple super phosphate, granular', '50 kg bag'),
    'sop': ('Fertiliser', 'Sulphate of potash', '50 kg bag'),
    'np': ('Fertiliser', 'Nitrophosphate', '50 kg bag'),
    'dap': ('Fertiliser', 'DAP (diammonium phosphate)', '50 kg bag'),
    'npk': ('Fertiliser', 'NPK', '50 kg bag'), 'cng-kg': ('Fuel', 'CNG', 'kg'),
    'cng': ('Fuel', 'CNG', 'kg or litre'),
}
# What the description must contain, so that a renumbered sheet cannot be read as another item.
WORDS = {'cement': 'cement', 'carpenter': 'carpenter', 'painter': 'painter', 'mason': 'mason', 'unskilled': 'unskilled',
         'plumber': 'plumber', 'electrician': 'electrician', 'cng': 'cng', 'cng-kg': 'cng', 'sona-urea': 'sona', 'kissan-urea': 'kissan',
         'other-urea': 'other urea', 'can': 'nitrate', 'ssp-granular': 'gr. 18', 'ssp-powder': 'pd. 18',
         'tsp': 'triple', 'sop': 'potash', 'np': 'nitro. phosphate', 'dap': 'amun', 'npk': 'npk'}

def month_of(title):
    m = re.search(r'for the month of (\w+)\s+(\d{4})', title)
    return f'{m[2]}-{MONTHS[m[1]]:02d}'


def read_xlsx(path):
    wb = openpyxl.load_workbook(path, data_only=True)
    if 'Items 52-66' not in wb.sheetnames:
        return None
    rows = [r for r in wb['Items 52-66'].iter_rows(values_only=True) if any(c is not None for c in r)]
    head = [re.sub(r'[^a-z]', '', str(c).lower()) for c in rows[1][3:20]]
    assert head == [c.lower() for c in CITIES], (path.name, head)
    out = [(int(r[0]), r[1].strip(), r[2].strip(), list(r[3:20]), r[20]) for r in rows[2:]]
    assert [o[0] for o in out] == sorted(NEW), path.name
    return month_of(rows[0][0]), out


def read_pdf(path):
    with pdfplumber.open(path) as pdf:
        page = next((p for p in pdf.pages if 'non-index' in (p.extract_text() or '')), None)
        if page is None:
            return None
        title = page.extract_text().split('\n')[0]
        lines = {}
        for c in sorted(page.chars, key=lambda c: (c['top'], c['x0'])):
            key = next((k for k in lines if abs(k - c['top']) < 3), c['top'])
            lines.setdefault(key, []).append(c)
    parsed = []
    for chars in lines.values():
        chars.sort(key=lambda c: c['x0'])
        text, at = '', []
        for i, c in enumerate(chars):
            if i and c['x0'] - chars[i - 1]['x1'] > 1.5:
                text += ' '
                at.append(None)
            text += c['text']
            at += [c] * len(c['text'])
        m = re.match(r'\s*(\d\d) *([A-Za-z].*?) *(50 Kg|Daily|P/Point|1 Kg)(?= |\d|$)', text)
        if not m or int(m[1]) not in OLD:
            continue
        cut = m.end()
        nums = [(float(n[0]), (at[cut + n.start()]['x0'] + at[cut + n.end() - 1]['x1']) / 2)
                for n in re.finditer(r'\d+\.\d\d', text[cut:])]
        parsed.append((int(m[1]), m[2].strip(), m[3], nums))
    parsed.sort()
    assert [p[0] for p in parsed] == sorted(OLD), (path.name, [p[0] for p in parsed])
    full = next(p for p in parsed if p[0] == 54)[3]          # cement is priced in every city
    assert len(full) == 18, (path.name, len(full))
    centre = [x for _, x in full]
    out = []
    for n, desc, unit, nums in parsed:
        cells = [None] * 18
        for v, x in nums:
            i = min(range(18), key=lambda i: abs(centre[i] - x))
            assert cells[i] is None and abs(centre[i] - x) < 12, (path.name, desc, v, x)
            cells[i] = v
        out.append((n, desc, unit, cells[:17], cells[17]))
    return month_of(title), out


def main():
    ap = argparse.ArgumentParser()
    raw = REPO.parent / 'raw_data'
    ap.add_argument('--raw', default=str(raw / 'pbs_spi_2019_2026' / 'sources'))
    ap.add_argument('--index', default=str(raw / 'pbs_spi_full_series_2019_2026' / 'pbs_monthly_sources_and_coverage.csv'))
    ap.add_argument('--out', default=str(REPO / 'app' / 'data' / 'warehouse'))
    a = ap.parse_args()
    files = sorted(Path(a.raw).glob('*.xlsx')) + sorted(Path(a.raw).glob('2019*.pdf'))
    index = {r[1]: (r[0], next(c for c in r if c.startswith('http'))) for r in list(csv.reader(open(a.index)))[1:]}

    rows, months, bad = [], [], []
    for f in files:
        got = read_xlsx(f) if f.suffix == '.xlsx' else read_pdf(f)
        if got is None:
            continue
        month, items = got
        assert month not in months, month
        months.append(month)
        ids = NEW if f.suffix == '.xlsx' else OLD
        for n, desc, unit, prices, avg in items:
            iid = ids[n]
            assert WORDS[iid] in desc.lower(), (f.name, n, desc)
            vals = [v for v in prices if v is not None]
            assert all(isinstance(v, (int, float)) and v > 0 for v in vals), (f.name, desc, vals)
            avg = avg or None                                # PBS prints 0.00 where no city has a price
            assert bool(vals) == (avg is not None), (f.name, desc, avg)
            if vals:
                mean = math.exp(sum(map(math.log, vals)) / len(vals)) if ids is NEW else sum(vals) / len(vals)
                if abs(mean - avg) > 0.02:
                    bad.append((month, iid, round(mean, 2), avg, len(vals)))
            g, name, per = ITEMS[iid]
            sid, url = index[month]
            for city, v in zip(CITIES, prices):
                rows.append((month, iid, g, name, desc, per, city, PROVINCE[city], v,
                             'reported' if v is not None else 'not_reported_by_pbs', avg, n, sid, url))
    print(len(months), 'months:', ' '.join(sorted(months)))
    for b in bad:
        print('  average does not reproduce:', b)
    assert not bad

    con = duckdb.connect()
    con.execute('SET threads TO 1')
    con.execute('CREATE TABLE t(month TEXT, item_id TEXT, item_group TEXT, item TEXT, description TEXT, unit TEXT, '
                'city TEXT, province TEXT, price_pkr DOUBLE, price_status TEXT, national_average_price_pkr DOUBLE, '
                'source_item_number INTEGER, source_id TEXT, source_url TEXT)')
    con.executemany('INSERT INTO t VALUES (' + ','.join('?' * 14) + ')', rows)
    out = Path(a.out) / 'city_wages_materials_monthly.parquet'
    con.execute(f"COPY (SELECT * FROM t ORDER BY item_id, city, month) TO '{out.as_posix()}' (FORMAT parquet, COMPRESSION zstd)")
    print(con.sql('SELECT count(*), count(price_pkr), count(DISTINCT item_id) FROM t').fetchone(), out.stat().st_size)


if __name__ == '__main__':
    main()
