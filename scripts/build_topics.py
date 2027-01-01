"""Topic pages: the general subjects people search for, one address each.

The Economy explorer holds sixteen topics on one URL, told apart by a #
fragment. Search engines drop the fragment, so "Pakistan GDP data" and
"Pakistan inflation data" had no page of their own to land on. Each page here
answers the question in its first line, prints the series as a table and a
chart that need no script, and links to the explorer and the tables behind it.

Every figure is read from the warehouse at build time; none is typed in.
Called by build_seo.py, which supplies the page chrome.
"""
import html
import json
import math
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
W = ROOT / "app/data/warehouse"
E = html.escape

# path, link text, what the page holds
TOPICS = [
    ("population", "Population", "Every census since 1951, by province and district"),
    ("gdp", "GDP", "Growth by sector since 1951-52"),
    ("inflation", "Inflation", "Monthly CPI, and every year since 1960"),
    ("trade", "Exports and imports", "Yearly totals and main partners"),
    ("literacy", "Literacy", "By province, sex and district, Census 2023"),
]
MONTHS = "January February March April May June July August September October November December".split()
# FATA was merged into Khyber Pakhtunkhwa in 2018; every year is shown on today's provinces.
PROVINCE = {"PUNJAB": "Punjab", "SINDH": "Sindh", "KHYBER PAKHTUNKHWA": "Khyber Pakhtunkhwa",
            "FATA": "Khyber Pakhtunkhwa", "BALOCHISTAN": "Balochistan", "ISLAMABAD": "Islamabad"}
ORDER = ["Punjab", "Sindh", "Khyber Pakhtunkhwa", "Balochistan", "Islamabad"]


def q(sql):
    return duckdb.sql(sql).fetchall()


def t(name):
    return f"'{W}/{name}.parquet'"


def pct(x, d=1):
    return "–" if x is None else f"{x:.{d}f}".replace("-", "−")


def table(caption, headers, rows):
    """First column is the row's name; the rest are figures, right-aligned."""
    head = "".join(f'<th scope="col"{"" if i == 0 else " class=num"}>{E(h)}</th>' for i, h in enumerate(headers))
    body = "".join("<tr><th scope=\"row\">" + r[0] + "</th>"
                   + "".join(f'<td class="num">{c}</td>' for c in r[1:]) + "</tr>" for r in rows)
    return (f'<div class="table-scroll" role="region" tabindex="0" aria-label="{E(caption, quote=True)}">'
            f'<table class="cols tp-table"><caption>{E(caption)}</caption><thead><tr>{head}</tr></thead>'
            f"<tbody>{body}</tbody></table></div>")


def ticks(lo, hi):
    step = 10 ** math.floor(math.log10(hi - lo))
    for m in (.5, 1, 2, 5, 10):
        if (hi - lo) / (step * m) <= 5:
            step *= m
            break
    a, b = math.floor(lo / step), math.ceil(hi / step)
    return [k * step for k in range(a, b + 1)]


def chart(caption, labels, series, unit="", kind="bar", every=None):
    """A static SVG: bars for one series, lines for two. A mark's value shows
    on hover through <title>; the table on the page carries the same figures."""
    w, h, L, R, T, B = 860, 260, 44, 32, 12, 26
    vals = [v for _, vs in series for v in vs if v is not None]
    tk = ticks(min(0, min(vals)), max(vals))
    lo, hi = tk[0], tk[-1]
    y = lambda v: T + (hi - v) / (hi - lo) * (h - T - B)
    n = len(labels)
    slot = (w - L - R) / n
    x = lambda i: L + slot * (i + .5)
    out = [f'<svg viewBox="0 0 {w} {h}" role="img" aria-label="{E(caption, quote=True)}">']
    for v in tk:
        out.append(f'<line class="{"zero" if v == 0 else "grid"}" x1="{L}" x2="{w - R}" y1="{y(v):.1f}" y2="{y(v):.1f}"/>'
                   f'<text x="{L - 7}" y="{y(v) + 4:.1f}" text-anchor="end">{v:g}</text>'.replace(">-", ">−"))
    every = every or max(1, round(n / 10))
    for i in range(n - 1, -1, -every):
        out.append(f'<text x="{x(i):.1f}" y="{h - 7}" text-anchor="middle">{E(str(labels[i]))}</text>')
    for s, (name, vs) in enumerate(series):
        if kind == "line":
            pts = " ".join(f"{x(i):.1f},{y(v):.1f}" for i, v in enumerate(vs) if v is not None)
            out.append(f'<polyline class="s{s}" points="{pts}"/>')
        for i, v in enumerate(vs):
            if v is None:
                continue
            tip = f"<title>{E(str(labels[i]))}: {E(name + ' ' if len(series) > 1 else '')}{pct(v)}{unit}</title>"
            if kind == "line":
                out.append(f'<circle class="s{s}" cx="{x(i):.1f}" cy="{y(v):.1f}" r="4">{tip}</circle>')
            else:
                bw = min(slot - 2, 34) if slot > 5 else slot * .7
                out.append(f'<rect class="s{s}" x="{x(i) - bw / 2:.1f}" y="{min(y(v), y(0)):.1f}" width="{bw:.1f}" '
                           f'height="{max(abs(y(v) - y(0)), .5):.1f}">{tip}</rect>')
    out.append("</svg>")
    key = ("" if len(series) == 1 else '<p class="tp-key">' + "".join(
        f'<span><i class="s{s}"></i>{E(nm)}</span>' for s, (nm, _) in enumerate(series)) + "</p>")
    return f'<figure class="tp-fig"><figcaption>{E(caption)}</figcaption>{key}{"".join(out)}</figure>'


def census_districts(**cells):
    """The 156 profile districts with Census 2023 cells read from the panel,
    each given as key=(table, indicator, sex). The profiles themselves are not
    used for values: where a district was split after 2017 they show the whole
    old district's figure on each part, so they cannot be listed or added."""
    ds = json.loads((ROOT / "app/data/district_profiles.json").read_text())["districts"]
    for d in ds:
        d["values"] = {}
    by = {d["census_name"]: d for d in ds}
    by["MALAKAND DISTRICT"] = by["MALAKAND PROTECTED AREA"]  # the one name the tables and the boundaries spell differently
    for key, (tab, ind, sex) in cells.items():
        rows = q(f"select district, value from {t('census_panel_2023')} where table_id='{tab}' and unit_type='district' "
                 f"and locality='all' and sex='{sex}' and indicator='{ind}'")
        assert len(rows) == 136 and not [n for n, _ in rows if n not in by], f"{key}: districts do not match the profiles"
        for n, v in rows:
            by[n]["values"][key] = v
    return ds


_LOC = None


def district_map(caption, districts, key, breaks, fmt, unit):
    """Districts shaded in five steps of one hue, grey where the census has no
    figure. Each is a link to its profile; its value shows on hover, and the
    district table on the page carries the same figures."""
    global _LOC
    from build_districts import KARACHI, Locator
    _LOC = _LOC or Locator()
    by = {d["code"]: d for d in districts}

    def shape(code, path):
        d = by.get(code)
        if not d:
            return ""
        got = d["values"].get(key)
        cls = "none" if got is None else f"b{sum(got >= x for x in breaks)}"
        say = f"{d['name']}: " + ("no census figure" if got is None else fmt(got) + unit)
        return (f'<a href="/districts/{d["slug"]}/" aria-label="{E(say, quote=True)}"><path class="{cls}" d="{path}">'
                f"<title>{E(say)}</title></path></a>")
    kp, kw, kh = _LOC._zoom_paths(_LOC.window(KARACHI[0]), KARACHI, 62)
    svg = (f'<svg viewBox="0 0 {_LOC.w:.0f} {_LOC.h:.0f}" role="group" aria-label="{E(caption, quote=True)}">'
           + "".join(shape(c, p) for c, p in _LOC.paths.items())
           + f'<g transform="translate(4 4)"><rect class="frame" x="-3" y="-3" width="{kw + 6:.0f}" height="{kh + 16:.0f}" rx="4"/>'
           + f'<svg x="-2.5" y="-2.5" width="{kw + 5:.0f}" height="{kh + 2.5:.0f}" viewBox="-2.5 -2.5 {kw + 5:.0f} {kh + 2.5:.0f}">'
           + "".join(shape(c, p) for c, p in kp.items()) + "</svg>"
           + f'<text x="{kw / 2:.0f}" y="{kh + 10:.0f}" text-anchor="middle">Karachi</text></g></svg>')
    names = [f"Under {breaks[0]:,}"] + [f"{a:,} to {b:,}" for a, b in zip(breaks, breaks[1:])] + [f"{breaks[-1]:,} and over"]
    key_ = "".join(f'<span><i class="b{i}"></i>{n}</span>' for i, n in enumerate(names)) + '<span><i class="none"></i>No census figure</span>'
    return f'<figure class="tp-fig tp-map"><figcaption>{E(caption)}</figcaption><p class="tp-key">{key_}</p>{svg}</figure>'


def profile_link(d):
    return f'<a href="/districts/{d["slug"]}/">{E(d["name"])}</a>'


def more(slug, links):
    others = "".join(f'<li><a href="/topics/{s}/">{E(n)}</a></li>' for s, n, _ in TOPICS if s != slug)
    return ('<h2>Charts, maps and downloads</h2><ul class="tp-links">'
            + "".join(f'<li><a href="{E(h)}">{E(x)}</a></li>' for h, x in links)
            + f'</ul><h2>More Pakistan data</h2><ul class="tp-links">{others}'
              '<li><a href="/districts/">District profiles</a></li><li><a href="/datasets/">Data catalogue</a></li></ul>')


def source(text):
    return f'<h2>Source and notes</h2><p class="tp-note">{text}</p>'


def population():
    nat = q(f"select census_year, sum(population) from {t('census_population_history')} where level='country' group by 1 order by 1")
    nat += q(f"select census_year, sum(population) from {t('census_population_history')} where level='district' and census_year in (2017,2023) group by 1 order by 1")
    prov = {}
    for y, p, v in q(f"select census_year, province, sum(population) from {t('census_population_history')} "
                     "where level='district' and census_year in (1998,2017,2023) group by 1,2"):
        k = (PROVINCE[p], y)
        prov[k] = prov.get(k, 0) + v
    for y in (1998, 2017, 2023):
        assert sum(prov[(p, y)] for p in ORDER) == dict(nat)[y], f"provinces do not add to the {y} total"
    last, prev = nat[-1], nat[-2]
    # The censuses are not whole years apart; PBS publishes its own growth rate.
    rows = [[str(y), f"{v:,.0f}", "–" if i == 0 else f"{(v / nat[i - 1][1] - 1) * 100:.1f}%"] for i, (y, v) in enumerate(nat)]
    prows = [[p] + [f"{prov[(p, y)]:,.0f}" for y in (1998, 2017, 2023)] + [f"{prov[(p, 2023)] / last[1] * 100:.1f}%"] for p in ORDER]
    desc = (f"Pakistan’s population was {last[1]:,.0f} in the {last[0]} census, up from {prev[1]:,.0f} in {prev[0]}. "
            f"Every census since {nat[0][0]}, with provinces and districts.")
    ds = census_districts(pop=("1", "POPULATION-2023 / ALL SEXES", "all"),
                          density=("1", "POPULATION-2023 / POPULATION DENSITY PER SQ.K.M", "all"))
    have = sorted((d for d in ds if "pop" in d["values"]), key=lambda d: -d["values"]["pop"])
    assert sum(d["values"]["pop"] for d in have) == last[1], "districts do not add to the national total"
    body = (chart("Population at each census, millions", [y for y, _ in nat], [("Population", [v / 1e6 for _, v in nat])], " million", every=1)
            + table("Population of Pakistan by census", ["Census", "Population", "Change since last census"], list(reversed(rows)))
            + table("Population by province", ["Province", "1998", "2017", "2023", "Share, 2023"], prows)
            + district_map("People per square kilometre by district, Census 2023", ds, "density", [50, 200, 500, 1000], lambda v: f"{v:,.0f}", " people per sq km")
            + table("Population by district, Census 2023", ["District", "Population", "People per sq km"],
                    [[profile_link(d), f"{d['values']['pop']:,.0f}", f"{d['values']['density']:,.0f}"] for d in have])
            + more("population", [("/places.html?lv=district&g=demographics&i=pop_total", "Map every district and tehsil"),
                                  ("/districts/", "Population of each district"),
                                  ("/datasets/census-population-history/", "Download: population by census, 1951 to 2023"),
                                  ("/datasets/census-panel-2023/", "Download: Census 2023 tables")])
            + source("Pakistan Bureau of Statistics, population censuses. The censuses exclude Azad Jammu and Kashmir and "
                     "Gilgit-Baltistan. Khyber Pakhtunkhwa includes the former Federally Administered Tribal Areas in every year. Districts created by a split after 2017 have their own figure here; their profile pages show the old district’s combined figure."))
    return "Pakistan population data: every census, 1951 to 2023", desc, body, ["census_population_history", "census_panel_2023"], "Pakistan population data"


def gdp():
    g = q(f"select fy, fy_end, gdp_growth_pct, agriculture_growth_pct, industry_growth_pct, services_growth_pct from {t('gdp_growth')} order by fy_end")
    usd = q(f"select year, value from {t('wdi_comparators')} where country_code='PAK' and indicator='NY.GDP.MKTP.CD' and value is not null order by year")
    l, p = g[-1], g[-2]
    uy, uv = usd[-1]
    desc = (f"Pakistan’s GDP grew {pct(l[2], 2)}% in {l[0]}, after {pct(p[2], 2)}% in {p[0]}, and was worth ${uv / 1e9:.0f} billion in {uy}. "
            f"Growth by sector for every year since {g[0][0]}.")
    body = (chart("Real GDP growth, % a year", [r[1] for r in g], [("GDP growth", [r[2] for r in g])], "%")
            + table("GDP growth by sector, %", ["Fiscal year", "GDP", "Agriculture", "Industry", "Services"],
                    [[r[0]] + [pct(x, 2) for x in r[2:]] for r in reversed(g)])
            + table("GDP in current US dollars", ["Year", "US$ billion"], [[str(y), f"{v / 1e9:,.1f}"] for y, v in reversed(usd[-25:])])
            + more("gdp", [("/finance.html#t=structure", "Charts: what the economy is made of"),
                           ("/datasets/gdp-growth/", "Download: GDP growth by sector"),
                           ("/datasets/gva-by-activity-annual/", "Download: value added by sector, annual"),
                           ("/datasets/gva-by-activity-quarterly/", "Download: value added by sector, quarterly")])
            + source("Growth: Pakistan Bureau of Statistics, national accounts annual tables, growth of gross value added at constant "
                     "basic prices, the headline measure. Industry is published from 2000-01. Fiscal years run July to June, and the "
                     "latest years are provisional and get revised. Dollar GDP: World Bank, World Development Indicators."))
    return f"Pakistan GDP data: growth by sector, {g[0][0]} to {l[0]}", desc, body, ["gdp_growth", "wdi_comparators"], "Pakistan GDP data"


def inflation():
    m = q(f"select obs_date, value from {t('sbp_observations')} where series_key='TS_GP_PT_CPI_M.P00011516' and value is not null order by 1")
    a = q(f"select year, value from {t('wdi_comparators')} where country_code='PAK' and indicator='FP.CPI.TOTL.ZG' and value is not null order by 1")
    name = lambda d: f"{MONTHS[d.month - 1]} {d.year}"
    (d, v), peak = m[-1], max(m, key=lambda r: r[1])
    ago = {(x.year, x.month): y for x, y in m}[(d.year - 1, d.month)]
    desc = (f"Consumer prices in Pakistan were {pct(v)}% higher in {name(d)} than a year earlier, against {pct(ago)}% in {name(d.replace(day=1, year=d.year - 1))}. "
            f"The peak in this series was {pct(peak[1])}%, in {name(peak[0])}.")
    grid = {}
    for x, y in m:
        grid.setdefault(x.year, {})[x.month] = y
    body = (chart("Consumer price inflation, % a year, by month", [f"{MONTHS[x.month - 1][:3]} {x.year}" for x, _ in m],
                  [("Inflation", [y for _, y in m])], "%", every=None)
            + table("Inflation by month, % on a year earlier", ["Year"] + [x[:3] for x in MONTHS],
                    [[str(y)] + [pct(grid[y].get(k)) for k in range(1, 13)] for y in sorted(grid, reverse=True)])
            + table("Average inflation by calendar year, %", ["Year", "Inflation"], [[str(y), pct(x)] for y, x in reversed(a)])
            + more("inflation", [("/finance.html#t=prices", "Charts: food, fuel, urban and rural prices"),
                                 ("/datasets/city-prices-monthly/", "Download: prices of essentials in 17 cities"),
                                 ("/datasets/sbp-observations/", "Download: State Bank series"),
                                 ("/datasets/wdi-comparators/", "Download: Pakistan beside its peers")])
            + source("By month: national consumer price index, compiled by the Pakistan Bureau of Statistics and published by the State "
                     "Bank of Pakistan, whose data may be reused for non-commercial purposes only. By calendar year: World Bank, World "
                     "Development Indicators."))
    return f"Pakistan inflation data: monthly CPI to {name(d)}", desc, body, ["sbp_observations", "wdi_comparators"], "Pakistan inflation data"


def trade():
    y = q(f"select fy, sum(exports_usd)/1e9, sum(imports_usd)/1e9 from {t('trade_monthly_totals')} where exports_usd is not null "
          "group by 1 having count(*)=12 order by 1")
    fy, ex, im = y[-1]
    def partners(col):
        return q(f"select country, {col}/1e9 from {t('trade_by_country')} where fy='{fy}' and period='FY_from_quarters' and {col} is not null order by 2 desc limit 10")
    nice = {"U.S.America": "United States"}
    def rows(ps, total):
        return [[E(nice.get(c, c)), f"{v:.1f}", f"{v / total * 100:.1f}%"] for c, v in ps]
    xs, ms = partners("exports_usd"), partners("imports_usd")
    the = lambda c: {"United States": "the United States", "United Arab Emirates": "the United Arab Emirates"}.get(nice.get(c, c), nice.get(c, c))
    desc = (f"Pakistan exported goods worth ${ex:.1f} billion and imported ${im:.1f} billion in {fy}, a deficit of ${im - ex:.1f} billion. "
            f"The largest buyer was {the(xs[0][0])}; the largest supplier was {the(ms[0][0])}.")
    body = (chart("Goods trade, US$ billion, by fiscal year", [r[0] for r in y], [("Exports", [r[1] for r in y]), ("Imports", [r[2] for r in y])], " billion", "line", every=3)
            + table("Pakistan’s exports and imports of goods, US$ billion", ["Fiscal year", "Exports", "Imports", "Balance"],
                    [[a, f"{b:.1f}", f"{c:.1f}", pct(b - c)] for a, b, c in reversed(y)])
            + table(f"Top ten export markets, {fy}", ["Country", "US$ billion", "Share of exports"], rows(xs, ex))
            + table(f"Top ten sources of imports, {fy}", ["Country", "US$ billion", "Share of imports"], rows(ms, im))
            + more("trade", [("/finance.html#t=basket", "Charts: what Pakistan buys and sells"),
                             ("/datasets/trade-by-country/", "Download: trade by partner"),
                             ("/datasets/trade-hs8/", "Download: trade by 8-digit product and country"),
                             ("/datasets/trade-monthly-totals/", "Download: monthly totals")])
            + source("Pakistan Bureau of Statistics, Pakistan Trade Pulse. Goods only, not services. Fiscal years run July to June. PBS "
                     "revised imports from 2020-21 upwards in August 2026, so older publications show lower figures."))
    return f"Pakistan trade data: exports and imports, {y[0][0]} to {fy}", desc, body, ["trade_monthly_totals", "trade_by_country"], "Pakistan export and import data"


def literacy():
    got = {}
    for p, s, i, v in q(f"select province_area, sex, indicator, sum(value) from {t('census_panel_2023')} where table_id='12' and "
                        "unit_type='district' and locality='all' and indicator in ('Literate >=10','Population >=10') group by 1,2,3"):
        for k in (PROVINCE[p], "Pakistan"):
            got[(k, s, i)] = got.get((k, s, i), 0) + v
    rate = lambda k, s: got[(k, s, "Literate >=10")] / got[(k, s, "Population >=10")] * 100
    ds = census_districts(lit=("12", "Literate %", "all"), lit_m=("12", "Literate %", "male"), lit_f=("12", "Literate %", "female"))
    order = sorted((d for d in ds if "lit" in d["values"]), key=lambda d: -d["values"]["lit"])
    hi, lo = order[0], order[-1]
    desc = (f"Pakistan’s literacy rate was {rate('Pakistan', 'all'):.2f}% in the 2023 census, for people aged 10 and over: {rate('Pakistan', 'male'):.2f}% of males and "
            f"{rate('Pakistan', 'female'):.2f}% of females. By district it runs from {lo['values']['lit']:.0f}% in {lo['name']} to {hi['values']['lit']:.0f}% in {hi['name']}.")
    body = (table("Literacy rate by province, ages 10 and over, %", ["Province", "All", "Male", "Female"],
                  [[k] + [pct(rate(k, s), 2) for s in ("all", "male", "female")] for k in ["Pakistan"] + ORDER])
            + district_map("Literacy rate by district, ages 10 and over, %, Census 2023", ds, "lit", [30, 45, 60, 75], lambda v: pct(v, 2), "%")
            + table("Literacy rate by district, ages 10 and over, %", ["District", "All", "Male", "Female"],
                    [[profile_link(d)] + [pct(d["values"][k], 2) for k in ("lit", "lit_m", "lit_f")] for d in order])
            + more("literacy", [("/places.html?lv=district&g=literacy&i=literacy_ratio_all", "Map: literacy by district and tehsil"),
                                ("/datasets/census-panel-2023/", "Download: Census 2023 tables"),
                                ("/datasets/district-indicators/", "Download: every district indicator")])
            + source(f"Pakistan Bureau of Statistics, Census 2023, table 12. {len(order)} districts have a figure. The census excludes Azad Jammu and "
                     "Kashmir and Gilgit-Baltistan. Household surveys give different national rates, because they ask a sample rather than everyone "
                     "and were run in other years. Khyber Pakhtunkhwa includes the former tribal areas. Districts created by a split after 2017 have their own figure here; their profile pages show the old district’s combined figure."))
    return "Pakistan literacy rate: by province and district, Census 2023", desc, body, ["census_panel_2023", "district_indicators"], "Pakistan literacy rate data"


def build_topics(seo):
    for (slug, name, _), make in zip(TOPICS, (population, gdp, inflation, trade, literacy)):
        title, desc, body, tables, heading = make()
        path = f"/topics/{slug}/"
        extra = [{"@type": "BreadcrumbList", "itemListElement": [
            {"@type": "ListItem", "position": 1, "name": seo.SITE_NAME, "item": seo.ORIGIN + "/"},
            {"@type": "ListItem", "position": 2, "name": heading, "item": seo.ORIGIN + path}]}]
        seo.page(path, title, desc, body, extra, heading)
    return len(TOPICS)
