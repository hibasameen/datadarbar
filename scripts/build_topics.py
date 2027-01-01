"""Topic pages: one address for each subject the homepage cards name.

The Economy explorer holds sixteen topics on one URL, told apart by a #
fragment. Search engines drop the fragment, so "Pakistan GDP data" and
"Pakistan inflation data" had no page of their own to land on. Each page here
answers the question in its first line and prints every series as a table that
needs no script. topics.js draws the charts from the same numbers, and, where
the source reaches districts, swaps in the one the reader picks.

The figures come from topic_data.py, read from the warehouse at build time;
none is typed in. Called by build_seo.py, which supplies the page chrome.

  /reports/<slug>/index.html       the page, with the country's figures
  /reports/<slug>/districts.json   every district's, fetched on the first pick
"""
import html
import json
from pathlib import Path

import topic_data as D

ROOT = Path(__file__).resolve().parents[1]
E = html.escape

# slug (= function in topic_data), link text, page title, heading, explorer that lights up
TOPICS = [
    ("population", "Population", "Pakistan population data: every census since 1951, by district", "Pakistan population data", "places"),
    ("education", "Education", "Pakistan education data: literacy rate and school enrolment by district", "Pakistan education and literacy data", "places"),
    ("health", "Health", "Pakistan health data: stunting, births and access to care by district", "Pakistan health data", "places"),
    ("work", "Work", "Pakistan employment data: men and women in work, by district", "Pakistan employment data", "places"),
    ("poverty", "Poverty", "Pakistan poverty data: multidimensional poverty by district", "Pakistan poverty data", "places"),
    ("crops", "Crops", "Pakistan crop data: wheat, rice, cotton, sugarcane and maize by district", "Pakistan crop production data", "places"),
    ("gdp", "GDP & growth", "Pakistan GDP data: growth by sector since 1951-52", "Pakistan GDP data", "economy"),
    ("industry", "Industry", "Pakistan industry data: factory output and workforce by district", "Pakistan industry data", "economy"),
    ("trade", "Trade", "Pakistan trade data: exports, imports and main partners", "Pakistan export and import data", "economy"),
    ("inflation", "Inflation", "Pakistan inflation data: monthly CPI and food prices", "Pakistan inflation data", "economy"),
    ("rupee", "The rupee", "Pakistan rupee exchange rate data: rupees per US dollar since 1947", "Pakistan rupee exchange rate data", "economy"),
    ("tax", "Budget & tax", "Pakistan tax and budget data: revenue, spending and public debt", "Pakistan tax and budget data", "state"),
    ("courts", "Courts", "Pakistan court data: cases pending, filed and decided by district", "Pakistan court data", "state"),
    ("crime", "Crime", "Pakistan crime data: offences recorded by police", "Pakistan crime data", "state"),
    ("power", "Power & gas", "Pakistan electricity data: load shedding, generation and gas", "Pakistan electricity and gas data", "state"),
    ("floods", "Floods", "Pakistan flood data: the 2022 floods by district", "Pakistan flood data", "state"),
]
# Reports that became part of another: old slug -> new address. The old page sends the reader on.
MOVED = {"literacy": "/reports/education/#literacy"}
# How the reports are grouped on the homepage and the index
GROUPS = [("People and places", "places"), ("Economy", "economy"), ("Government and services", "state")]
EXPLORER = {"places": "Places", "economy": "Economy", "state": "State"}
PROVINCES = ["Punjab", "Sindh", "Khyber Pakhtunkhwa", "Balochistan", "Islamabad Capital Territory", "Azad Jammu & Kashmir", "Gilgit-Baltistan"]


def table(caption, headers, rows, cls=""):
    """First column is the row's name; the rest are figures, right-aligned."""
    head = "".join(f'<th scope="col"{"" if i == 0 else " class=num"}>{E(h)}</th>' for i, h in enumerate(headers))
    body = "".join("<tr><th scope=\"row\">" + r[0] + "</th>" + "".join(f'<td class="num">{c}</td>' for c in r[1:]) + "</tr>" for r in rows)
    return (f'<div class="table-scroll {cls}" role="region" tabindex="0" aria-label="{E(caption, quote=True)}">'
            f'<table class="cols tp-table"><caption>{E(caption)}</caption><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>')


def facts(rows):
    return "".join(f"<div><dt>{E(a)}</dt><dd>{E(b)}<small>{E(c)}</small></dd></div>" for a, b, c in rows)


def figure(f):
    """The frame topics.js draws into, holding the country's figures as a table."""
    rows = [[E(l)] + [D.n(v[i], f["dp"]) for v in f["v"]] for i, l in enumerate(f["l"])]
    return (f'<figure class="tp-fig" data-fig="{f["id"]}"><figcaption>{E(f["cap"])}<span class="tp-who">{E(f["who"])}</span></figcaption><p class="tp-key"></p><div class="tp-plot"></div>'
            + f'<p class="tp-fnote">{E(f["note"])}</p><details><summary>Figures</summary><div class="tp-data">{table(f["cap"], [""] + f["s"], rows)}</div></details></figure>')


_LOC = None


def district_map(m):
    """Districts shaded in five steps of one hue, grey where there is no
    figure. Each is a link that picks the district on this page."""
    global _LOC
    from build_districts import KARACHI, Locator
    _LOC = _LOC or Locator()
    br = m["breaks"]

    def shape(code, path):
        d = D.BY.get(code)
        if not d:
            return ""
        v = m["v"].get(code)
        cls = "none" if v is None else f"b{sum(v >= x for x in br)}"
        say = f"{d['name']}: " + ("no figure" if v is None else D.n(v, m["dp"]) + m["unit"])
        return (f'<a href="?d={d["slug"]}" data-d="{d["slug"]}" aria-label="{E(say, quote=True)}"><path class="{cls}" d="{path}"><title>{E(say)}</title></path></a>')
    kp, kw, kh = _LOC._zoom_paths(_LOC.window(KARACHI[0]), KARACHI, 62)
    svg = (f'<svg viewBox="0 0 {_LOC.w:.0f} {_LOC.h:.0f}" role="group" aria-label="{E(m["cap"], quote=True)}">'
           + "".join(shape(c, p) for c, p in _LOC.paths.items())
           + f'<g transform="translate(4 4)"><rect class="frame" x="-3" y="-3" width="{kw + 6:.0f}" height="{kh + 16:.0f}" rx="4"/>'
           + f'<svg x="-2.5" y="-2.5" width="{kw + 5:.0f}" height="{kh + 2.5:.0f}" viewBox="-2.5 -2.5 {kw + 5:.0f} {kh + 2.5:.0f}">'
           + "".join(shape(c, p) for c, p in kp.items()) + "</svg>"
           + f'<text x="{kw / 2:.0f}" y="{kh + 10:.0f}" text-anchor="middle">Karachi</text></g></svg>')
    names = [f"Under {br[0]:,}"] + [f"{a:,} to {b:,}" for a, b in zip(br, br[1:])] + [f"{br[-1]:,} and over"]
    key = "".join(f'<span><i class="b{i}"></i>{x}</span>' for i, x in enumerate(names)) + '<span><i class="none"></i>No figure</span>'
    return f'<figure class="tp-fig tp-map"><figcaption>{E(m["cap"])}</figcaption><p class="tp-key">{key}</p>{svg}</figure>'


def picker(places, note):
    by = {d["slug"]: d for d in D.DS}
    groups = ""
    for p in PROVINCES:
        ds = sorted((by[s] for s in places if by[s]["province"] == p), key=lambda d: d["name"])
        if ds:
            groups += f'<optgroup label="{E(p)}">' + "".join(f'<option value="{d["slug"]}">{E(d["name"])}</option>' for d in ds) + "</optgroup>"
    return (f'<div class="tp-pick"><label for="tpPick">Show figures for</label><select id="tpPick"><option value="">All of Pakistan</option>{groups}</select>'
            f'<a id="tpProfile" href="/districts/" hidden>Full district profile</a>' + (f'<p>{E(note)}</p>' if note else "") + "</div>")


def grid(figs):
    """Two columns that fill independently, since the map is twice a chart's
    height; on a phone the columns dissolve and --i restores the order."""
    hs = [f.replace("<figure ", f'<figure style="--i:{i}" ', 1) for i, (f, _) in enumerate(figs)]
    left, right = hs[0::2], hs[1::2]
    if len(figs) > 1 and figs[1][1]:
        left, right = [hs[0]] + hs[2:3] + hs[4::2], [hs[1]] + hs[3::2]
    return f'<div class="tp-grid"><div>{"".join(left)}</div><div>{"".join(right)}</div></div>'


def topic_page(slug, name, title, heading, section, seo, t):
    places = t["places"]
    body = []
    go = t["links"][0][0]
    kicker = f'<p class="tp-kind"><a href="/reports/">Reports</a></p>'
    body.append(f'<p class="tp-go"><a href="{E(go)}">Explore this data in {EXPLORER[section]}</a></p>')
    if places:
        body.append(picker(places, t.get("picknote", "")))
    body.append(f'<dl class="tp-facts" id="tpFacts" aria-live="polite">{facts(t["facts"])}</dl>')
    drawn = {f["id"]: figure(f) for f in t["figs"]}
    if t["map"]:
        drawn["map"] = district_map(t["map"])
    if t.get("sections"):
        body.append('<p class="tp-jump">' + "".join(f'<a href="#{a}">{E(h)}</a>' for a, h, _, _ in t["sections"]) + "</p>")
        for anchor, h, say, items in t["sections"]:
            body.append(f'<h2 id="{anchor}" class="tp-sec">{E(h)}</h2><p class="tp-say">{E(say)}</p>'
                        + grid([(district_map(x), True) if isinstance(x, dict) else (drawn[x], x == "map") for x in items]))
        used = [x for *_, items in t["sections"] for x in items if isinstance(x, str)]
        assert sorted(used) == sorted(drawn), f"{slug}: a chart is missing from the sections, or is in two"
    else:
        ids = [f["id"] for f in t["figs"]]
        if t["map"]:
            ids.insert(1, "map")
        body.append(grid([(drawn[i], i == "map") for i in ids]))
    body += [table(*x) for x in t["tables"]]
    if places and t.get("dtable"):
        cap, heads, rows = t["dtable"]
        # code order is the builder's: highest first
        body.append(f'<details class="tp-all"><summary>{E(cap)}</summary>'
                    + table(cap, ["District"] + heads, [[f'<a href="/districts/{D.SLUG[c]}/">{E(D.NAME[c])}</a>'] + v for c, v in rows.items()]) + "</details>")
    others = "".join(f'<li><a href="/reports/{s}/">{E(x)}</a></li>' for s, x, *_ in TOPICS if s != slug)
    body.append('<h2>More detail and downloads</h2><ul class="tp-links">' + "".join(f'<li><a href="{E(h)}">{E(x)}</a></li>' for h, x in t["links"]) + "</ul>")
    body.append(f'<h2>Source and notes</h2><p class="tp-note">{E(t["source"])}</p>')
    body.append(f'<h2>More Pakistan data</h2><ul class="tp-links">{others}<li><a href="/districts/">District profiles</a></li><li><a href="/datasets/">Data catalogue</a></li></ul>')
    spec = {"figs": t["figs"], "facts": t["facts"], "title": f"{title} — {seo.SITE_NAME}"}
    body.append('<script type="application/json" id="tpSpec">' + json.dumps(spec, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c") + "</script>")
    body.append(f'<script src="{seo.asset("/assets/js/topics.js")}" defer></script>')
    path = f"/reports/{slug}/"
    crumb = [{"@type": "BreadcrumbList", "itemListElement": [
        {"@type": "ListItem", "position": 1, "name": seo.SITE_NAME, "item": seo.ORIGIN + "/"},
        {"@type": "ListItem", "position": 2, "name": "Reports", "item": seo.ORIGIN + "/reports/"},
        {"@type": "ListItem", "position": 3, "name": heading, "item": seo.ORIGIN + path}]}]
    seo.page(path, title, t["desc"], "\n".join(body), crumb, heading, here="reports/", kicker=kicker)
    out = ROOT / "app/reports" / slug / "districts.json"
    if places:
        out.write_text(json.dumps(places, ensure_ascii=False, separators=(",", ":")) + "\n")
    elif out.exists():
        out.unlink()
    return len(places or {})


def index_page(data, seo):
    """/reports/: every report by subject, then the districts."""
    out = []
    for label, sec in GROUPS:
        rows = "".join(
            f'<li><a href="/reports/{s}/"><b>{E(n)}</b><strong>{E(h[0])}</strong><small>{E(h[1])}</small><span>{E(data[s]["desc"])}</span></a></li>'
            for s, n, _, _, x in TOPICS if x == sec for h in [D.head(s, data[s])])
        out.append(f'<section class="rp-group"><h2>{E(label)}</h2><ul class="rp-list">{rows}</ul></section>')
    groups = ""
    for p in PROVINCES:
        ds = sorted((d for d in D.DS if d["province"] == p), key=lambda d: d["name"])
        groups += f'<details><summary>{E(p)}<small>{len(ds)}</small></summary><ul class="tp-links">' + "".join(f'<li><a href="/districts/{d["slug"]}/">{E(d["name"])}</a></li>' for d in ds) + "</ul></details>"
    out.append(f'<section class="rp-group" id="districts"><h2>By district</h2><p class="rp-sub">One report for each of Pakistan’s {len(D.DS)} districts, across every subject. <a href="/districts/">See them on a map</a>.</p><div class="rp-prov">{groups}</div></section>')
    extra = [{"@type": "CollectionPage", "name": "Pakistan data reports", "url": seo.ORIGIN + "/reports/",
              "hasPart": [{"@type": "WebPage", "name": h, "url": seo.ORIGIN + f"/reports/{s}/"} for s, _, _, h, _ in TOPICS]}]
    seo.page("/reports/", "Pakistan data reports: the latest figures by subject and district",
             "The latest official figures on one subject or one district of Pakistan, with charts, tables and sources. To map, filter or combine the data yourself, use Places, Economy or State.",
             "\n".join(out), extra, "Reports", here="reports/")


def load():
    return {row[0]: getattr(D, row[0])() for row in TOPICS}


def build_topics(seo):
    data = load()
    for row in TOPICS:
        topic_page(*row, seo, data[row[0]])
    index_page(data, seo)
    for old, new in MOVED.items():
        d = ROOT / "app/reports" / old
        d.mkdir(exist_ok=True)
        (d / "districts.json").unlink(missing_ok=True)
        path, _, frag = new.partition("#")
        (d / "index.html").write_text(
            f'<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"/>\n<title>{old.title()} — {seo.SITE_NAME}</title>\n'
            f'<link rel="canonical" href="{seo.ORIGIN}{path}"/>\n<meta http-equiv="refresh" content="0; url={new}"/>\n'
            f'<script>location.replace("{path}"+location.search+"#{frag}");</script>\n</head><body style="font-family:system-ui;padding:40px;background:#faf7ef;color:#17301f">\n'
            f'This report is now part of <a href="{new}">{E(next(x[1] for x in TOPICS if x[0] in path))}</a>.\n</body></html>\n')
    return len(TOPICS)
