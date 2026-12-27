"""Rebuild the product-level trade blocks of econ_data.js from trade_hs8.

econ_data.js is a committed artefact that no script here assembles. trade.js
reads four of its blocks that come from trade_hs8: sections, products, tree
(the treemap) and trade_extra (partner profiles and movers). This rebuilds
those four and leaves every other byte of the file as it was. The totals and
partners blocks stay too: trade.js replaces both with DD_TRADE.

The rules are the ones the committed blocks follow:

  sections, products, tree   from the commodity total rows
  trade_extra                from the partner rows
  tree                       the 12 largest products of a chapter, then one
                             "Other (n items)" entry
  2017-18 exports            not in trade_hs8 (UN Comtrade); kept as they are

Only plain imports and exports count. Re-imports and re-exports are separate
directions in trade_hs8 and are not in these charts.

    python3 etl/economy/build_trade_detail_payload.py            # write
    python3 etl/economy/build_trade_detail_payload.py --compare  # report only
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "etl"))
from splice_econ_industry import PREFIX, top_level_spans  # noqa: E402

JS = REPO / "app/assets/js/econ_data.js"
TABLE = REPO / "app/data/warehouse/trade_hs8.parquet"
BLOCKS = ("sections", "products", "tree", "trade_extra")
MIDDOT = chr(183)
PARTNERS = 101  # the countries with a profile in trade_extra


def label(text):
    return text.title()


def build(econ, table):
    """The blocks, rebuilt. Section and chapter names come from `econ`."""
    con = duckdb.connect()
    src = f"'{Path(table).as_posix()}'"
    section_of, section_name = {}, {}
    for direction in econ["tree"].values():
        for year in direction.values():
            for s in year:
                section_name[s["section"]] = s["name"]
                for c in s["chapters"]:
                    if c["code"].isdigit():
                        section_of[c["code"]] = s["section"]

    out = {"sections": {}, "products": {}, "tree": {}}
    for direction in ("export", "import"):
        rows = defaultdict(list)
        for year, hs8, name, v in con.execute(f"""
                SELECT fiscal_year, hs8, commodity, fy_value_kpkr / 1e6 FROM {src}
                WHERE direction = ? AND country IS NULL
                ORDER BY fiscal_year, fy_value_kpkr DESC NULLS LAST, hs8""", [direction]).fetchall():
            rows[year].append((hs8, label(name), v))
        for block in out:
            out[block][direction] = {}
        for year in econ["tree"][direction]:
            if year not in rows:
                for block in out:
                    if year in econ[block][direction]:
                        out[block][direction][year] = econ[block][direction][year]
                continue
            sections = defaultdict(lambda: defaultdict(list))
            listed = defaultdict(int)  # every code PBS lists, with a value or not
            first = {}
            for hs8, name, v in rows[year]:
                listed[hs8[:2]] += 1
                first.setdefault(hs8[:2], name)
                items = sections[section_of[hs8[:2]]][hs8[:2]]
                if v:
                    items.append((hs8, name, v))
            tree = []
            for section, chapters in sections.items():
                entries = []
                for code, items in chapters.items():
                    shown = [{"hs8": h, "name": n, "bn": round(v, 3)} for h, n, v in items[:12]]
                    if len(items) > 12:
                        shown.append({"hs8": code + "XXXXXX", "name": f"Other ({listed[code] - 12} items)",
                                      "bn": round(sum(v for _, _, v in items[12:]), 3)})
                    entries.append((sum(v for _, _, v in items), {
                        "code": code,
                        "name": f"{code} {MIDDOT} {first[code].split(',')[0][:22]}",
                        "bn": round(sum(v for _, _, v in items), 3), "products": shown}))
                entries.sort(key=lambda e: -e[0])
                tree.append((sum(e[0] for e in entries), section, [e[1] for e in entries]))
            tree.sort(key=lambda s: -s[0])
            out["tree"][direction][year] = [
                {"section": s, "name": section_name[s], "bn": round(v, 2), "chapters": c} for v, s, c in tree]
            out["sections"][direction][year] = [
                {"section": s, "name": section_name[s], "bn": round(v, 2)} for v, s, _ in tree]
            out["products"][direction][year] = [
                {"hs8": h, "name": n, "section": section_of[h[:2]], "bn": round(v, 2)}
                for h, n, v in rows[year][:25] if v]
    out["trade_extra"] = {**econ["trade_extra"], **partners_and_movers(con, src, econ, section_of, section_name)}
    return out


def partners_and_movers(con, src, econ, section_of, section_name):
    """trade_extra.sel, .country and .movers, from the partner rows."""
    chapter_name = {row["code"]: row["name"] for d in econ["trade_extra"]["movers"].values()
                    for row in d["chapter"]["span"]}
    flows = {"exp": "export", "imp": "import"}
    product_name = {}
    for key in con.execute(f"SELECT direction, fiscal_year, hs8, commodity FROM {src} "
                           "WHERE direction IN ('export', 'import') AND country IS NULL").fetchall():
        product_name[key[:3]] = " ".join(label(key[3]).split())

    def name_of(lv, code, direction, *years):
        if lv != "product":
            return (section_name if lv == "section" else chapter_name).get(code, code)
        return next((product_name[direction, y, code] for y in years if (direction, y, code) in product_name), code)

    level_of = {"section": lambda h: section_of[h[:2]], "chapter": lambda h: h[:2], "product": lambda h: h}
    trade = defaultdict(float)
    for direction, year, country, hs8, v in con.execute(f"""
            SELECT direction, fiscal_year, country, hs8, sum(fy_value_kpkr) / 1e6 FROM {src}
            WHERE direction IN ('export', 'import') AND country IS NOT NULL AND fy_value_kpkr IS NOT NULL
            GROUP BY ALL ORDER BY ALL""").fetchall():
        trade[direction, year, label(country), hs8] += v
    years = {d: sorted({k[1] for k in trade if k[0] == d}) for d in flows.values()}
    latest = max(years["import"])

    series = defaultdict(lambda: defaultdict(lambda: defaultdict(float)))
    detail = defaultdict(lambda: defaultdict(float))
    by_code = {d: {lv: defaultdict(lambda: defaultdict(float)) for lv in level_of} for d in flows.values()}
    for (direction, year, country, hs8), v in trade.items():
        flow = "exp" if direction == "export" else "imp"
        series[country][year][flow] += v
        if not v:
            continue
        for lv, code in level_of.items():
            by_code[direction][lv][year][code(hs8)] += v
            if year == latest:
                detail[country, lv, flow][code(hs8)] += v

    size = {c: sum(s[latest].values()) for c, s in series.items() if latest in s}
    chosen = sorted(size, key=lambda c: -size[c])[:PARTNERS]
    country = {}
    for c in chosen:
        level = {}
        for lv in level_of:
            level[lv] = {}
            for flow in flows:
                ranked = sorted(detail[c, lv, flow].items(), key=lambda kv: -kv[1])
                level[lv][flow] = [{"code": k, "name": name_of(lv, k, flows[flow], latest), "bn": round(v, 2)}
                                   for k, v in (ranked[:8] if lv == "product" else ranked)]
        s = {}
        for flow, direction in flows.items():
            for year in years[direction]:
                if flow in series[c].get(year, {}):
                    s.setdefault(year, {})[flow] = round(series[c][year][flow], 2)
        country[c] = {"series": s, "level": level}

    def window(direction, lv, y0, y1):
        a, b = by_code[direction][lv][y0], by_code[direction][lv][y1]
        rows = []
        for code in sorted(set(a) | set(b)):
            v0, v1 = a.get(code, 0.0), b.get(code, 0.0)
            pct = round((v1 - v0) / v0 * 100, 1) if v0 > 0 else None
            rows.append((code, v0, v1, round(v1 - v0, 2), pct))
        ranked = sorted(rows, key=lambda r: -abs(r[3]))
        if lv == "product":
            sized = [r for r in rows if r[4] is not None and round(max(r[1], r[2]), 2) >= 1]
            picked = (ranked[:40] + sorted(sized, key=lambda r: -r[4])[:22] + sorted(sized, key=lambda r: r[4])[:22])
            ranked = list({r[0]: r for r in picked}.values())
        return [{"code": c, "name": name_of(lv, c, direction, y1, y0), "v0": round(v0, 2), "v1": round(v1, 2),
                 "delta": d, "pct": p, "y0": y0, "y1": y1}
                for c, v0, v1, d, p in ranked]

    movers = {d: {lv: {"span": window(d, lv, years[d][0], years[d][-1]),
                       "yoy": {b: window(d, lv, a, b) for a, b in zip(years[d], years[d][1:])}}
                  for lv in level_of} for d in econ["trade_extra"]["movers"]}
    return {"sel": [{"name": c, "exp": round(series[c][latest].get("exp", 0), 1),
                     "imp": round(series[c][latest].get("imp", 0), 1)} for c in chosen],
            "country": country, "movers": movers}


def differences(old, new, path=""):
    if isinstance(old, dict) and isinstance(new, dict):
        for k in list(old) + [k for k in new if k not in old]:
            if k not in old or k not in new:
                yield f"{path}/{k}: only in {'committed' if k in old else 'rebuilt'}"
            else:
                yield from differences(old[k], new[k], f"{path}/{k}")
    elif isinstance(old, list) and isinstance(new, list):
        if len(old) != len(new):
            yield f"{path}: {len(old)} entries, rebuilt {len(new)}"
        for i, (a, b) in enumerate(zip(old, new)):
            yield from differences(a, b, f"{path}[{i}]")
    elif old != new:
        yield f"{path}: {old!r}, rebuilt {new!r}"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--table", type=Path, default=TABLE)
    parser.add_argument("--compare", action="store_true", help="report the differences and write nothing")
    args = parser.parse_args()

    text = JS.read_text(encoding="utf-8")
    spans = top_level_spans(text)
    econ = {k: json.loads(text[a:b]) for k, (a, b) in spans.items()}
    new = build(econ, args.table)
    changes = {k: list(differences(econ[k], new[k], k)) for k in BLOCKS}
    for block, found in changes.items():
        print(f"{block}: {len(found):,} differences")
        if args.compare:
            print("".join(f"  {line}\n" for line in found[:20]), end="")
    if args.compare:
        return
    for key in sorted(BLOCKS, key=lambda k: -spans[k][0]):  # last first, so the spans stay valid
        a, b = spans[key]
        text = text[:a] + json.dumps(new[key], separators=(",", ":")) + text[b:]
    after = top_level_spans(text)
    if list(after) != list(spans):
        sys.exit("econ_data.js: the splice changed the top-level keys")
    JS.write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
