#!/usr/bin/env python3
"""Build readable research pages from the same published data as the explorer.

Run from any directory. No network, third-party packages or data reconstruction.
"""
import html
import json
import re
from pathlib import Path
from xml.etree.ElementTree import Element, SubElement, tostring

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "app"

# The header and footer belong to etl/apply_shell.py, which writes them into
# every page under app/. These pages are generated rather than edited, so they
# import the same definition instead of carrying a copy - a copy is how the
# chrome came to render differently on different pages before.
import sys
sys.path.insert(0, str(ROOT / "etl"))
import apply_shell as _shell
ORIGIN = "https://atlas.adaad.org"
ESC = html.escape
LICENSE = "https://creativecommons.org/licenses/by/4.0/"
SITE_NAME = "Pakistan Data Atlas"
TAGLINE = "Pakistan in Numbers"
# The share card's address carries a fingerprint of the file. Link previews
# (X, WhatsApp, Slack, LinkedIn) cache the image by its URL, so a new card at
# the old address kept showing the old one; a new fingerprint is a new URL.
import hashlib as _hashlib
OG_IMAGE = ORIGIN + "/assets/img/og-preview.png?v=" + _hashlib.sha256(
    (APP / "assets/img/og-preview.png").read_bytes()).hexdigest()[:10]
ADAAD = "https://adaad.org/"
# The same @ids adaad.org declares, so the three sites resolve to one publisher and one author.
PUBLISHER = {"@type": "Organization", "@id": ADAAD + "#publisher", "name": "Adaad", "url": ADAAD}
PERSON = {"@type": "Person", "@id": ADAAD + "about/#hiba-sameen", "name": "Hiba Sameen", "url": ADAAD + "about/", "sameAs": ["https://github.com/hibasameen", "https://www.linkedin.com/in/hiba-sameen-86750819/", "https://scholar.google.com/citations?user=FaZDLEUAAAAJ"]}
# Share-card tags for generated pages; the hand-written pages keep their own og:image.
SHARE_TAGS = f'<meta property="og:type" content="website"><meta property="og:site_name" content="{SITE_NAME}"><meta property="og:image" content="{OG_IMAGE}"><meta property="og:image:width" content="1200"><meta property="og:image:height" content="630"><meta name="twitter:card" content="summary_large_image"><meta name="twitter:image" content="{OG_IMAGE}">'
DATASET_NAMES = {
    "budget_lines": "Pakistan federal budget line items",
    "census_panel_2017": "Pakistan Census 2017 district and tehsil tables",
    "census_panel_1998": "Pakistan Census 1998 on 2023 district and tehsil boundaries",
    "census_panel_1951_1981": "Pakistan Census 1951-1981 population on 2023 districts",
    "census_population_history": "Pakistan population by census 1951-2023, by district and province",
    "census_admin_units_1951_1998": "Pakistan population by district and tehsil, censuses 1951 to 1998",
    "census1998_district_glance": "Pakistan Census 1998 district summaries",
    "census_series_index": "Pakistan census map series index",
    "census_panel_2023": "Pakistan Census 2023 district and tehsil tables",
    "district_indicators": "Pakistan district census and survey indicators",
    "file_catalog": "Pakistan statistical source-file catalogue",
    # geography: the frames, the crosswalks, and which key joins what
    "district_crosswalk_2017_2023": "Pakistan district boundary changes, Census 2017 to 2023",
    "subdistrict_crosswalk_2017_2023": "Pakistan tehsil boundary changes, Census 2017 to 2023",
    "district_crosswalk_cod_2023": "Pakistan COD-AB districts matched to Census 2023 districts",
    "census_unit_map": "Pakistan census units mapped to 2023 boundaries",
    "district_boundaries": "Pakistan district boundaries as a table, for drawing maps",
    "geography_keys": "Pakistan place identifiers and which ones join safely",
    "diaspora_emigrants_district": "Pakistan registered emigrants by district of origin",
    "crops_district_fy": "Pakistan crop area, production and yield by district",
    "agri_census_2024_district": "Pakistan farms, land, livestock and machinery by district (Agricultural Census 2024)",
    "agri_census_2024_long": "Pakistan Agricultural Census 2024, every published table",
    "agri_census_2010_district": "Pakistan farms, farm area and tenure by district (Agricultural Census 2010)",
    "agri_census_2010_long": "Pakistan Agricultural Census 2010, every published table",
    "agri_census_2010_tables": "Pakistan Agricultural Census 2010, index of tables and columns",
    "agri_credit_district": "Pakistan agricultural credit by district, 2007 to 2024 (State Bank of Pakistan)",
    "agri_credit_long": "Pakistan district agricultural credit, every published cell (State Bank of Pakistan)",
    "city_prices_monthly": "Pakistan monthly prices of essential items in 17 cities, 2019 to 2026",
    "city_wages_materials_monthly": "Pakistan daily wages, cement and fertiliser prices in 17 cities",
    "city_price_items": "Pakistan city price items: specifications, units and coverage",
    "econ_census_2023_district": "Pakistan establishments and workforce by district (Economic Census 2023)",
    "econ_census_2023_psic": "Pakistan establishments and workforce by industry and district (Economic Census 2023)",
    "econ_census_2023_unit_type": "Pakistan shops, factories, schools and other establishments by district (Economic Census 2023)",
    "census_entities": "Pakistan buildings and facilities counted by Census 2023",
    "gdp_growth": "Pakistan GDP growth by sector since 1951",
    "gdp_indicators": "Pakistan GDP, per-capita income and exchange rate",
    "gva_by_activity_annual": "Pakistan value added by sector, annual",
    "gva_by_activity_quarterly": "Pakistan value added by sector, quarterly",
    "fbr_tax_collection": "Pakistan federal tax collection by head since 1992",
    "trade_by_country": "Pakistan imports and exports by trading partner",
    "trade_by_group": "Pakistan imports and exports by commodity group",
    "trade_monthly_totals": "Pakistan monthly trade totals since 2003",
    "trade_reconciliation": "Pakistan trade totals reconciled against their parts",
    "diaspora_remittances_monthly": "Remittances to Pakistan by month",
    "diaspora_emigrants_by_skill": "Pakistan emigrants by skill level",
    "diaspora_destinations": "Pakistan emigrants by destination country",
    "diaspora_occupations": "Pakistan emigrants by occupation",
    "place_indicators": "Pakistan district and tehsil indicators on 2023 boundaries",
    "place_indicator_index": "Index of every Pakistan district and tehsil indicator",
    "lsm_qim": "Pakistan large-scale manufacturing index",
    "lsm_sector_indices": "Pakistan manufacturing sector indices",
    "mouza_crosswalk": "Pakistan Mouza Census geographic crosswalk",
    "mouza_tehsil": "Pakistan rural facilities by tehsil, Mouza Census 2020",
    "mpi_districts": "Pakistan district multidimensional poverty estimates",
    "national_accounts": "Pakistan national accounts and GDP tables",
    "sbp_observations": "Pakistan monetary and external statistics, SBP series",
    "sbp_handbook_series": "Pakistan long-run money, GDP, prices and public finance, SBP Handbook",
    "imf_pakistan_fiscal": "Pakistan public finances since 1950, IMF",
    "wdi_comparators": "Pakistan compared with neighbours and peers, World Bank",
    "sbp_series_catalog": "State Bank of Pakistan series catalogue",
    "schools_pk": "Pakistan government schools with positions and provenance",
    "school_access_district": "Pakistan district distance to the nearest girls' and boys' school",
    "school_access_tehsil": "Pakistan tehsil distance to the nearest girls' and boys' school",
    "school_distance_stats": "Pakistan distance-to-school distributions by sex and level",
    "school_layer_coverage": "Pakistan school layer coverage ledger",
    "school_validation_district": "Pakistan school layer validation against the Mouza Census, by district",
    "school_validation_tehsil": "Pakistan school layer validation against the Mouza Census, by tehsil",
    "school_validation_summary": "Pakistan school layer validation scorecard",
    "census_enrolment_5_16_by_sex": "Pakistan district enrolment aged 5–16 by sex, Census 2023",
    "health_access_tehsil": "Pakistan tehsil travel time to the nearest health facility",
    "health_access_district": "Pakistan district travel time to the nearest health facility",
    "health_facilities_pk": "Pakistan health facilities, public and private, with positions",
    "healthsites_osm_2019": "Pakistan health amenities mapped on OpenStreetMap",
    "tehsil_nightlights": "Pakistan tehsil night-time lights",
    "tehsil_satellite": "Pakistan tehsil wealth, population and satellite indicators",
    "trade_hs8": "Pakistan imports and exports by HS8 product and country",
    # justice, policing, energy and disasters - published with the State
    # explorer rather than held back in the desktop warehouse
    "ljcp_case_flows": "Pakistan court case flows and pendency by province",
    "ljcp_judicial_strength": "Pakistan judicial posts, filled and vacant",
    "ljcp_court_districts": "Pakistan court backlog by district",
    "ljcp_judges_province": "Pakistan judges in post by province",
    "police_crime_annual": "Pakistan reported offences by police force and year",
    "conflict_events": "Pakistan conflict events, 1989 to 2025 (UCDP)",
    "conflict_district_year": "Pakistan conflict events and deaths by district and year, 1989 to 2025",
    "police_crime_district": "Pakistan reported offences by district",
    "sindh_crime_annual": "Sindh reported crime by category and year",
    "sindh_fir_daily": "Sindh first information reports, daily running totals",
    "nepra_plants": "Pakistan power plants, fuel and installed capacity",
    "nepra_plant_years": "Pakistan power plants by report year, with the capacity reported that year",
    "nepra_disco_annual": "Pakistan electricity distribution companies, annual",
    "climate_events": "Pakistan flood, drought and cyclone alerts since 2001",
    "climate_impacts": "Pakistan monsoon deaths, injuries and damage, NDMA reports",
}
# Issue 4's tables carry their titles in the list that defines them.
from issue4.tables import TABLES as _ISSUE4
DATASET_NAMES.update({t["name"]: t["title"] for t in _ISSUE4})
BASE_PAGES = {
    "index.html": ("Pakistan Data Atlas: Open Pakistan Data on Census, Economy & Trade", "Free Pakistan data from official sources: population and census, GDP, inflation, trade, budget and district statistics, as maps, charts and downloads. Published by Adaad."),
    "state.html": ("Pakistan Federal Tax Collection & Public Money \u2014 Pakistan Data Atlas", "Pakistan's federal tax collection by head since 1991-92, and what the courts, police and energy regulators publish: load shedding, rooftop solar, gas, oil and gas royalties, the 2022 floods and reservoirs."),
    "places.html": ("Pakistan District Dashboard: Census Panel 1951\u20132023 \u2014 Pakistan Data Atlas", "Dashboard of {places_n} indicators for Pakistan's 156 districts and 649 tehsils: census panel 1951\u20132023, surveys, poverty, agriculture, facilities, climate and satellite data on one map."),
    # trade.html and money.html were their own pages and are redirects now:
    # Economy is one page, and _retired() keeps them out of the sitemap. The
    # title below has to cover all fifteen topics, because it is the only
    # page any of them has.
    "finance.html": ("Pakistan GDP, Trade, Inflation & Budget Data — Pakistan Data Atlas", "Pakistan's economy in one place: GDP and sector shares since 1951, large-scale manufacturing, the federal budget, exports and imports by product and partner, the rupee, inflation, interest rates, remittances, the external balance, money and public finances since 1950, mining, crop prices and greenhouse gas emissions, and Pakistan beside its peers."),
    "query.html": ("Pakistan Open Data Database: Query & Download — Pakistan Data Atlas", "Query a database of Pakistan census, trade, budget and State Bank data in your browser, or download the documented tables for your own analysis."),
    "about.html": ("About Pakistan Data Atlas — Pakistan in Numbers", "What Pakistan Data Atlas is, what it covers across Places, Economy and State, how it is built and who built it."),
    "connect.html": ("Pakistan Data in Claude, ChatGPT and Codex: MCP Connector — Pakistan Data Atlas", "Add Pakistan Data Atlas to Claude, ChatGPT or Codex: a free, read-only MCP connector for Pakistan's district, census, trade and budget statistics, with sources and caveats."),
    "privacy.html": ("Privacy — Pakistan Data Atlas", "What Pakistan Data Atlas records when you use the website or its connector for AI assistants and how long it is kept."),
    "terms.html": ("Terms of Use — Pakistan Data Atlas", "Terms for the Pakistan Data Atlas website, its downloads and its connector for AI assistants: data licences, accuracy, fair use and warranty."),
    "methods.html": ("Methods and Sources — Pakistan Data Atlas", "What Pakistan Data Atlas is, where every figure comes from, how districts are matched across boundary changes, and what each source will and will not support."),
}


def _retired(p: Path) -> bool:
    """A page that only redirects somewhere else does not belong in a sitemap.

    Naming them one by one drifts - economy.html and poverty.html were listed,
    then map.html, about.html and methodology.html retired and were not. The
    page says what it is: a redirect carries noindex.
    """
    try:
        head = p.read_text(encoding="utf-8")[:2000]
    except OSError:
        return True
    return 'name="robots" content="noindex"' in head or 'http-equiv="refresh"' in head


def asset(rel):
    """A site asset's address with a fingerprint of its contents. Generated
    pages linked their CSS and JS bare, so a phone kept a stale stylesheet
    after a deploy; a changed file is now a new URL."""
    return rel + "?v=" + _hashlib.sha256((APP / rel.lstrip("/")).read_bytes()).hexdigest()[:8]


def norm(value):
    return re.sub(r"[^a-z0-9]+", " ", value.lower()).strip()


def number(value):
    if value is None:
        return "Unavailable"
    if isinstance(value, (float, int)):
        return f"{value:,.2f}".rstrip("0").rstrip(".") if isinstance(value, float) else f"{value:,}"
    return str(value)


def ld(value):
    return json.dumps(value, ensure_ascii=False).replace("<", "\\u003c")


def metadata(title, description, path, extra=None, tags=""):
    url = ORIGIN + path
    graph = [{"@type": "WebPage", "@id": url + "#page", "url": url, "name": title, "description": description, "inLanguage": "en", "isPartOf": {"@id": ORIGIN + "/#website"}}]
    if path == "/":
        graph.append({"@type": "WebSite", "@id": ORIGIN + "/#website", "url": url, "name": SITE_NAME, "alternateName": ["Data Darbar", TAGLINE, "ڈیٹا دربار"], "description": description, "inLanguage": "en", "isPartOf": {"@id": ADAAD + "#website"}, "creator": PERSON, "publisher": PUBLISHER})
    if extra:
        graph.extend(extra if isinstance(extra, list) else [extra])
    return f'''<!-- SEO:START -->
<title>{ESC(title)}</title>
<meta name="description" content="{ESC(description, quote=True)}">
<link rel="canonical" href="{url}">
<meta property="og:title" content="{ESC(title, quote=True)}">
<meta property="og:description" content="{ESC(description, quote=True)}">
<meta property="og:url" content="{url}">
<meta name="twitter:title" content="{ESC(title, quote=True)}">
<meta name="twitter:description" content="{ESC(description, quote=True)}">
{tags}<script type="application/ld+json">{ld({"@context": "https://schema.org", "@graph": graph})}</script>
<!-- SEO:END -->'''


ICONS = ('<link rel="icon" type="image/svg+xml" href="/assets/img/favicon.svg"/><link rel="icon" type="image/png" sizes="32x32" '
         'href="/assets/img/favicon-32.png"/><link rel="apple-touch-icon" href="/assets/img/apple-touch-icon.png"/>')


def patch_metadata(file, title, description, path):
    text = file.read_text()
    text = re.sub(r"<!-- SEO:START -->.*?<!-- SEO:END -->\n?", "", text, flags=re.S)
    text = re.sub(r"<title>.*?</title>\s*", "", text, flags=re.S | re.I)
    text = re.sub(r'<meta\b[^>]*(?:name|property)=["\'](?:description|og:title|og:description|og:url|twitter:title|twitter:description)["\'][^>]*>\s*', "", text, flags=re.I)
    text = re.sub(r'<link\b[^>]*rel=["\']canonical["\'][^>]*>\s*', "", text, flags=re.I)
    # Every page shares the one social card. Pages carried their own og:image
    # or none: Places, State, About and Methods posted with no picture, and
    # Economy with an August card that still paired it with the budget and
    # gave the old github.io address. Strip whatever a page had and set the
    # same tags the generated pages use.
    text = re.sub(r'<meta\b[^>]*(?:name|property)=["\'](?:og:image(?::width|:height)?|og:type|og:site_name|twitter:card|twitter:image)["\'][^>]*>\s*', "", text, flags=re.I)
    # Five pages (the AI connector, About, Methods, Privacy, Terms) had no
    # favicon of their own. Every base page carries the same three tags.
    text = re.sub(r'<link\b[^>]*rel=["\'](?:icon|apple-touch-icon)["\'][^>]*>\s*', "", text, flags=re.I)
    text = re.sub(r'(<meta name="viewport"[^>]*>)\s*', lambda m: m[1] + "\n" + ICONS + "\n", text, count=1)
    text = text.replace("</head>", metadata(title, description, path, tags=SHARE_TAGS) + "\n</head>", 1)
    # One copyright line across the three sites; the data is CC BY, so nothing is "all rights reserved".
    text = text.replace("&copy; 2026 Hiba Sameen. All rights reserved.", "&copy; 2026 Hiba Sameen")
    # The standalone URLs remain useful to crawlers and to readers without JS.
    text = re.sub(r'href="#"\s+data-modal="(about|methodology)"', lambda m: f'href="{m[1]}.html"', text)
    # The footer is apply_shell.py's alone. This used to append a second row of
    # links (district profiles, catalogue, Adaad, Aiwan) that apply_shell then
    # stripped, so the page depended on which script ran last - and the deploy
    # runs only this one. District Profiles moved into the shell's footer.
    text = re.sub(r'<span data-research-links>.*?</span>', "", text, flags=re.S)
    file.write_text(text)


# The site chrome, as index.html and dictionary.html carry it: the same header,
# The header, mobile menu and footer come from etl/apply_shell.py with
# root-absolute paths, so a page two directories deep resolves them. The active
# entry is baked in by that module rather than resolved at runtime.


def page(path, title, description, body, extra=None, heading=None, here=None, kicker=""):
    target = APP / path.strip("/") / "index.html" if path.endswith("/") else APP / path.strip("/")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(f'''<!DOCTYPE html><html lang="en"><head>
<meta charset="UTF-8"/><meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover"/>
<meta name="theme-color" content="#0c3a1e"/>
<link rel="icon" type="image/svg+xml" href="/assets/img/favicon.svg"/><link rel="icon" type="image/png" sizes="32x32" href="/assets/img/favicon-32.png"/><link rel="apple-touch-icon" href="/assets/img/apple-touch-icon.png"/>
<link rel="preconnect" href="https://fonts.googleapis.com"/><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin/>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet"/>
<link rel="stylesheet" href="{asset("/assets/css/shell.css")}"/>\n<link rel="stylesheet" href="{asset("/assets/css/research.css")}"/>
{metadata(f"{title} — {SITE_NAME}", description, path, extra, SHARE_TAGS)}
</head><body>
<a class="skip" href="#main">Skip to content</a>
{_shell.header(here or path, root="/")}
<main id="main" class="wrap">
<div class="hero">{kicker}<h1>{ESC(heading or title)}</h1><p>{ESC(description)}</p></div>
{body}
</main>
{_shell.footer(root="/")}
<script src="{asset("/assets/js/modals.js")}"></script>
<script src="{asset("/assets/js/analytics.js")}"></script>
<script src="{asset("/assets/js/shell.js")}"></script>\n</body></html>''')


def table(headers, rows, caption):
    return '<div class="table-scroll" role="region" tabindex="0" aria-label="' + ESC(caption, quote=True) + '"><table class="cols"><caption>' + ESC(caption) + '</caption><thead><tr>' + ''.join('<th scope="col">' + ESC(h) + '</th>' for h in headers) + '</tr></thead><tbody>' + ''.join('<tr>' + ''.join('<td>' + ESC(str(v)) + '</td>' for v in row) + '</tr>' for row in rows) + '</tbody></table></div>'


def modal_content(variable):
    # Reuse the full, maintained method notes rather than a second summary.
    source = (APP / "assets/js/modals.js").read_text()
    match = re.search(r"\bvar\s+" + variable + r"\s*=\s*`([^`]*)`\s*;", source)
    assert match and "${" not in match[1] and chr(92) not in match[1], "Unsupported modal template"
    content = match[1].replace("https://hibasameen.github.io/datadarbar/", ORIGIN + "/")
    content = re.sub(r"<(\/?)h([3-6])", lambda m: "<" + m[1] + "h" + str(int(m[2]) - 1), content)
    return '<div class="method-content">' + content + '</div>'


def build():
    # District profiles - one for each of the 156 districts on the 2023
    # frame, and their index - are their own module, which reads the
    # profile data etl/places/build_profiles.py writes from the warehouse.
    from build_districts import build_districts
    n_profiles = build_districts(sys.modules[__name__])
    # The catalogue - index, a page per table, the boundaries - is its own
    # module; it reads the same catalog.json and uses this file's chrome.
    from build_catalogue import build_catalogue
    n_tables = build_catalogue(sys.modules[__name__])
    # The general subjects people search for, one address each.
    from build_topics import build_topics
    n_topics = build_topics(sys.modules[__name__])
    # The dictionary folded into the catalogue's field search. Its old
    # anchors named tables, so they still land on the table's own page.
    (APP / "dictionary.html").write_text(
        '<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"/>\n'
        '<title>Pakistan Data Atlas \u2014 Dictionary</title>\n'
        '<meta name="robots" content="noindex"/>\n'
        f'<link rel="canonical" href="{ORIGIN}/datasets/"/>\n'
        '<meta http-equiv="refresh" content="0; url=datasets/#fields"/>\n'
        "<script>var h=location.hash.slice(1);location.replace(h?'datasets/'+h.replace(/_/g,'-')+'/':'datasets/#fields');</script>\n"
        '</head><body style="font-family:system-ui;padding:40px;background:#faf7ef;color:#17301f">\n'
        'The dictionary is now part of the <a href="datasets/#fields">data catalogue</a>, '
        'which searches every field in every table.\n</body></html>\n')
    # Methodology merged into Methods when the redesign collapsed the pages.
    # It stays as a redirect rather than a page, so an old link still lands and
    # the same text is not published at two URLs. About came back as a page of
    # its own (30 Sep 2026) and is in BASE_PAGES.
    for path, title, what, frag in (
        ("/methodology.html", "Methodology", "Methodology and sources",
         "#places-the-map"),
    ):
        (APP / path.strip("/")).write_text(
            '<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"/>\n'
            f'<title>Pakistan Data Atlas \u2014 {title}</title>\n'
            '<meta name="robots" content="noindex"/>\n'
            f'<link rel="canonical" href="{ORIGIN}/methods.html"/>\n'
            f'<meta http-equiv="refresh" content="0; url=methods.html{frag}"/>\n'
            f"<script>location.replace('methods.html{frag}' + location.hash);</script>\n"
            '</head><body style="font-family:system-ui;padding:40px;'
            'background:#faf7ef;color:#17301f">\n'
            f'{what} now lives on the <a href="methods.html{frag}">Methods</a> '
            'page. Redirecting&hellip;\n</body></html>\n')

    # The count was typed into the description and went stale the first time
    # the index changed - it said 5,801 for weeks after the index held 5,635.
    # Read from the payload the page ships, as the homepage already does.
    _px = (APP / "data/places_index.js").read_text()
    places_n = f"{len(json.loads(_px[_px.index('{'):_px.rindex('}') + 1])['dp']):,}"
    for file, (title, description) in BASE_PAGES.items():
        description = description.replace("{places_n}", places_n)
        patch_metadata(APP / file, title, description, "/" if file == "index.html" else "/" + file)
    sitemap = Element("urlset", xmlns="http://www.sitemaps.org/schemas/sitemap/0.9")
    paths = ["/" if p.name == "index.html" and p.parent == APP else "/" + str(p.relative_to(APP)).removesuffix("index.html") if p.name == "index.html" else "/" + str(p.relative_to(APP)) for p in APP.rglob("*.html") if not _retired(p)]
    for path in sorted(set(paths)):
        SubElement(SubElement(sitemap, "url"), "loc").text = ORIGIN + path
    (APP / "sitemap.xml").write_bytes(tostring(sitemap, encoding="utf-8", xml_declaration=True))
    (APP / "robots.txt").write_text(robots_txt())
    print(f"Built {n_profiles} district profiles, {n_tables} dataset pages, {n_topics} topic pages and {len(set(paths))} sitemap entries.")


# Crawlers that collect pages for AI training or bulk datasets, kept off the
# whole site. A crawler that answers a person's question in the moment (a
# "-User" agent) is listed too, because the request was to keep bots out of
# the data, not to choose between them.
AI_AND_BULK_CRAWLERS = [
    "GPTBot", "OAI-SearchBot", "ChatGPT-User",
    "ClaudeBot", "Claude-User", "Claude-SearchBot", "anthropic-ai",
    "CCBot", "Google-Extended", "GoogleOther", "Applebot-Extended",
    "PerplexityBot", "Perplexity-User", "Bytespider", "Amazonbot",
    "meta-externalagent", "meta-externalfetcher", "meta-webindexer",
    "meta-externalads", "FacebookBot",
    "cohere-ai", "cohere-training-data-crawler", "Diffbot", "AI2Bot", "Ai2Bot-Dolma",
    "YouBot", "Timpibot", "ImagesiftBot", "omgili", "omgilibot", "img2dataset",
    "DataForSeoBot", "PetalBot", "MistralAI-User", "DuckAssistBot", "Kangaroo Bot",
    "PanguBot", "Webzio-Extended", "ICC-Crawler", "SemrushBot-OCOB", "VelenPublicWebCrawler",
]


def robots_txt():
    """The pages are for reading and for search engines; the data the pages
    load is for the people using them. Every crawler is kept out of /data/,
    and AI-training and bulk crawlers out of the whole site. robots.txt binds
    only crawlers that honour it - enforcement against the rest needs a proxy
    in front of GitHub Pages (see docs/bot-protection.md)."""
    lines = ["# Pakistan Data Atlas - crawling policy", "#",
             "# Search engines may index the pages. The data files the pages load",
             "# (/data/) are not for crawling, and AI-training and bulk crawlers are",
             "# not welcome anywhere on the site.", ""]
    for ua in AI_AND_BULK_CRAWLERS:
        lines.append(f"User-agent: {ua}")
    lines += ["Disallow: /", "", "User-agent: *", "Disallow: /data/", "Allow: /", "",
              f"Sitemap: {ORIGIN}/sitemap.xml", ""]
    return "\n".join(lines)


if __name__ == "__main__":
    build()
