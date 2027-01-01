"""The figures behind each topic page, read from the warehouse.

One function per topic returns a dict:
  desc      the sentence under the heading, with the latest figures in it
  facts     [[label, value, small print], ...] for the country
  figs      the charts: see fig()
  places    {slug: {"k": facts, "f": {fig id: {"v": values, "note": ...}}}}
  map       the shaded district map, or None
  sections  [(anchor, heading, sentence, [fig id, 'map', or a second map])]; without it the charts run on
  tables    [(caption, headers, rows)] that belong under the charts
  links, source

A chart's `places` values use the chart's own labels, so a district's line can
be drawn beside the country's. Nothing is estimated here: a district without a
figure has none, and where a source published one figure for a wider area the
entry says so in `note`.
"""
import json
import re
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
W = ROOT / "app/data/warehouse"
MONTHS = "January February March April May June July August September October November December".split()
ORDER = ["Punjab", "Sindh", "Khyber Pakhtunkhwa", "Balochistan", "Islamabad"]
# FATA was merged into Khyber Pakhtunkhwa in 2018; every year is shown on today's provinces.
PROVINCE = {"PUNJAB": "Punjab", "SINDH": "Sindh", "KHYBER PAKHTUNKHWA": "Khyber Pakhtunkhwa",
            "FATA": "Khyber Pakhtunkhwa", "BALOCHISTAN": "Balochistan", "ISLAMABAD": "Islamabad"}
SEXES = ["Male", "Female"]


def q(sql):
    return duckdb.sql(sql).fetchall()


def t(name):
    return f"'{W}/{name}.parquet'"


def n(x, d=0):
    return "–" if x is None else f"{x:,.{d}f}".replace("-", "−")


def pc(x, d=1):
    return "–" if x is None else n(x, d) + "%"


def rnd(x, d=2):
    return None if x is None else round(float(x), d)


def nth(i):
    return f"{i}{'th' if 10 <= i % 100 <= 20 else {1: 'st', 2: 'nd', 3: 'rd'}.get(i % 10, 'th')}"


def ranks(vals):
    """{key: '61st highest of 136'}; equal values share a rank."""
    def say(i, of):
        return f"highest of {of}" if i == 1 else f"lowest of {of}" if i == of else f"{nth(i)} highest of {of}"
    xs = sorted((v for v in vals.values() if v is not None), reverse=True)
    return {k: say(xs.index(v) + 1, len(xs)) for k, v in vals.items() if v is not None}


def fig(id, cap, labels, names, values, unit="", dp=1, kind="line", x=None, compare=False, note="", who="Pakistan"):
    """One chart. values: a list per name, as long as labels. x: numeric
    positions when the labels are unevenly spaced years. compare: a district's
    line may be read against the country's (rates, never counts)."""
    for v in values:
        assert len(v) == len(labels), f"{id}: {len(v)} values for {len(labels)} labels"
    return dict(id=id, cap=cap, l=[str(a) for a in labels], s=names, v=[[rnd(a, dp) for a in v] for v in values],
                u=unit, dp=dp, kind=kind, x=x, cmp=compare, note=note, who=who)


def frame():
    ds = json.loads((ROOT / "app/data/district_profiles.json").read_text())["districts"]
    by = {d["code"]: d for d in ds}
    return ds, by


DS, BY = frame()
SLUG = {d["code"]: d["slug"] for d in DS}
NAME = {d["code"]: d["name"] for d in DS}


def spread(rows):
    """{map_key: value} to {code: (value, shared?)}: a figure published for a
    footprint of several districts belongs to each, flagged as shared."""
    out = {}
    for mk, v in rows:
        codes = [c for c in (mk or "").split() if c in BY]
        for c in codes:
            if len(codes) == 1 or c not in out:
                out[c] = (v, len(codes) > 1)
    return out


def census23(tab, ind, sex="all", col=None):
    w = f" and col_label='{col}'" if col else ""
    return dict(q(f"select map_key, value from {t('census_panel_2023')} where table_id='{tab}' and unit_type='district' "
                  f"and locality='all' and sex='{sex}' and indicator='{ind}'{w}"))


def div(a, b):
    return None if a is None or not b else 100 * a / b


def places_from(codes):
    return {SLUG[c]: {"k": [], "f": {}} for c in codes}


# ── places ──────────────────────────────────────────────────────────────────

def population():
    hist = q(f"select level, census_year, population from {t('census_population_history')} where level='country' "
             f"union all select 'd', census_year, sum(population) from {t('census_population_history')} where level='district' and census_year>=2017 group by 2")
    nat = {y: v for _, y, v in hist}
    yrs = sorted(nat)
    pop, dens = census23("1", "POPULATION-2023 / ALL SEXES"), census23("1", "POPULATION-2023 / POPULATION DENSITY PER SQ.K.M")
    grow, urb = census23("1", "2017-2023 AVERAGE ANNUAL G.RATE"), census23("1", "POPULATION-2023 / URBAN PROPORTION")
    assert sum(pop.values()) == nat[2023], "districts do not add to the national total"
    prov = {}
    for y, p, v in q(f"select census_year, province, sum(population) from {t('census_population_history')} where level='district' and census_year>=1998 group by 1,2"):
        prov[(PROVINCE[p], y)] = prov.get((PROVINCE[p], y), 0) + v
    for y in (1998, 2017, 2023):
        assert sum(prov[(p, y)] for p in ORDER) == nat[y], f"provinces do not add to the {y} total"
    bands = [b for b, in q(f"select distinct indicator from {t('census_panel_2023')} where table_id='4' and indicator not in ('ALL AGES','BELOW 1') order by 1")]
    lab = [b.replace(" -- ", "–").replace("75 & ABOVE", "75+").lstrip("0") if b != "00 -- 04" else "0–4" for b in bands]
    lab = [x.replace("5–09", "5–9") for x in lab]
    age = {}
    for c, b, s, v in q(f"select map_key, indicator, sex, value from {t('census_panel_2023')} where table_id='4' and unit_type='district' and locality='all' and sex in ('male','female')"):
        age[(c, b, s)] = v
        age[("PK", b, s)] = age.get(("PK", b, s), 0) + (v or 0)
    def pyramid(c):
        tot = sum(age.get((c, b, s)) or 0 for b in bands for s in ("male", "female"))
        return [[rnd(div(age.get((c, b, s)), tot), 1) for b in bands] for s in ("male", "female")]
    ground = {c: mk.split() for mk, in q(f"select distinct map_key from {t('census_population_history')} where level='district'") for c in mk.split()}
    P = places_from(pop)
    rk, rd = ranks(pop), ranks(dens)
    for c in pop:
        h = BY[c]["series"]["population"]
        pts = dict(map(tuple, h["pts"])) if h else {}
        wide = h and h["relation"] != "exact" and pts.get(2023) != pop[c]
        p = P[SLUG[c]]
        p["k"] = [["Population, 2023", n(pop[c]), rk[c]], ["People per sq km", n(dens[c]), rd[c]],
                  ["Growth a year, 2017 to 2023", pc(grow[c], 2), ""], ["Urban", pc(urb.get(c)), "of the population"]]
        p["f"]["time"] = {"v": [[pts.get(y) for y in yrs]]}
        if wide:
            p["f"]["time"]["note"] = ("This line covers " + ", ".join(NAME[x] for x in ground[c] if x in NAME) + " together, because the boundary between them has moved. "
                                      "That is the smallest area counted alike in every census.")
        p["f"]["age"] = {"v": pyramid(c)}
    return dict(
        desc=f"Pakistan’s population was {n(nat[2023])} in the 2023 census, up from {n(nat[2017])} in 2017. Every census since 1951, by province and district.",
        facts=[["Population, 2023", n(nat[2023]), ""], ["Population, 2017", n(nat[2017]), ""], ["Increase since 2017", pc((nat[2023] / nat[2017] - 1) * 100), "in six years"]],
        figs=[fig("time", "Population at each census", yrs, ["Population"], [[nat[y] for y in yrs]], "", 0, "line", yrs),
              fig("age", "Share of the population by age, 2023", lab, SEXES, pyramid("PK"), "%", 1, "bar", compare=True)],
        places=P, map=dict(cap="People per square kilometre, 2023", v=dens, breaks=[50, 200, 500, 1000], dp=0, unit=" people per sq km"),
        tables=[("Population by province", ["Province", "1998", "2017", "2023", "Share, 2023"],
                 [[p] + [n(prov[(p, y)]) for y in (1998, 2017, 2023)] + [pc(div(prov[(p, 2023)], nat[2023]))] for p in ORDER])],
        dtable=("Population by district, Census 2023", ["Population", "People per sq km", "Growth a year"],
                {c: [n(pop[c]), n(dens[c]), pc(grow[c], 2)] for c in sorted(pop, key=lambda c: -pop[c])}),
        links=[("/places.html?lv=district&g=demographics&i=pop_total", "Map every district and tehsil"),
               ("/datasets/census-population-history/", "Download: population by census"), ("/datasets/census-panel-2023/", "Download: Census 2023 tables")],
        source="Pakistan Bureau of Statistics, population censuses. The censuses exclude Azad Jammu and Kashmir and Gilgit-Baltistan. "
               "Khyber Pakhtunkhwa includes the former tribal areas in every year.")


def literacy():
    """The literacy half of the education report."""
    rate = {}   # (code or 'PK' or province, year, sex) -> %
    for sx in ("all", "male", "female"):
        lit, pop = census23("12", "Literate >=10", sx), census23("12", "Population >=10", sx)
        for c in lit:
            rate[(c, 2023, sx)] = div(lit[c], pop[c])
        rate[("PK", 2023, sx)] = div(sum(lit.values()), sum(pop.values()))
        for p in ORDER:
            cs = [c for c in lit if (BY[c]["province"] if BY[c]["province"] != "Islamabad Capital Territory" else "Islamabad") == p]
            rate[(p, 2023, sx)] = div(sum(lit[c] for c in cs), sum(pop[c] for c in cs))
    # 2017: five-year age groups, from counts so that merged units add up
    A = {}
    shared17 = {}
    for mk, ind, col, sx, v in q(f"""select map_key, indicator, col_label, sex, sum(value) from {t('census_panel_2017')} where table_id='12'
            and unit_type='district' and locality='all' and sex in ('all','male','female') and col_label in ('TOTAL','TOTAL POPULATION') and map_key is not null group by all"""):
        codes = mk.split()
        for c in codes:
            A[(c, ind, sx, col)] = A.get((c, ind, sx, col), 0) + (v or 0)
            if len(codes) > 1:
                shared17[c] = codes
        A[("PK", ind, sx, col)] = A.get(("PK", ind, sx, col), 0) + (v or 0)
    r17 = lambda c, ind, sx: div(A.get((c, ind, sx, "TOTAL")), A.get((c, ind, sx, "TOTAL POPULATION")))
    bands = sorted({k[1] for k in A if k[1] != "10 AND ABOVE"}, reverse=True)
    def born(b):
        if b.startswith("75"):
            return "Before 1943"
        lo, hi = (int(x) for x in b.split(" -- "))
        return f"{2017 - hi}–{(2017 - lo) % 100:02d}"
    cohorts = [born(b) for b in bands]
    # 1998: PBS's printed rates by district; the country from the tehsil counts, which reproduce PBS's 43.92
    nat98 = dict(q(f"""select sex, 100*sum(value) filter (where col_label='LITERATE')/sum(value) filter (where col_label='POPULATION 10+')
        from {t('census_panel_1998')} where table_id='tehsil' and indicator='LITERACY (10+)' and province_area<>'FATA' group by 1"""))
    assert round(nat98["all"], 2) == 43.92
    d98 = {}
    for sx in ("all", "male", "female"):
        rows = q(f"""select map_key, count(*), max(value), string_agg(distinct district, ', '), max(districts_2017) from {t('census_panel_1998')} where table_id='glance' and sex='{sx}'
            and indicator='LITERACY RATIO (10+)' and unit_type='district' and map_key is not null group by 1""")
        for mk, k, v, dname, _ in rows:
            if k > 1:      # several 1998 districts on one footprint: their rates cannot be added
                continue
            for c in mk.split():
                d98[(c, sx)] = (v, mk.split(), dname)
    ages = ["10 - 12", "13 - 14", "15 - 24", "25 - 40", "41 - 60", ">60"]
    G = {}
    for c, col, ind, sx, v in q(f"""select map_key, col_label, indicator, sex, value from {t('census_panel_2023')} where table_id='13a' and unit_type='district'
            and locality='all' and sex in ('male','female') and indicator in ('Literate','Population')"""):
        a = col.replace("AGE BRACKETS / ", "")
        G[(c, a, sx, ind)] = v
        G[("PK", a, sx, ind)] = G.get(("PK", a, sx, ind), 0) + (v or 0)
    by_age = lambda c: [[div(G.get((c, a, s, "Literate")), G.get((c, a, s, "Population"))) for a in ages] for s in ("male", "female")]
    cohort = lambda c: [[r17(c, b, s) for b in bands] for s in ("male", "female")]
    codes = [c for c in BY if (c, 2023, "all") in rate]
    rk = {s: ranks({c: rate[(c, 2023, s)] for c in codes}) for s in ("all", "male", "female")}
    P = places_from(codes)
    for c in codes:
        p = P[SLUG[c]]
        m, f = rate[(c, 2023, "male")], rate[(c, 2023, "female")]
        p["k"] = [["Literacy, 2023", pc(rate[(c, 2023, "all")]), rk["all"][c]], ["Male", pc(m), rk["male"][c]],
                  ["Female", pc(f), rk["female"][c]], ["Gap", n(m - f, 1) + " points", "male minus female"]]
        a98 = [d98.get((c, s), (None, [c], ""))[0] for s in ("male", "female")]
        a17 = [r17(c, "10 AND ABOVE", s) for s in ("male", "female")]
        p["f"]["time"] = {"v": [[rnd(a98[i], 1), rnd(a17[i], 1), rnd([m, f][i], 1)] for i in (0, 1)]}
        wide = d98.get((c, "all"), (None, [c], ""))[1]
        notes = []
        if len(wide) > 1:
            notes.append(f"The 1998 figure covers {d98[(c, 'all')][2].title().replace(' District', '')} district as it was then, now {', '.join(NAME[x] for x in wide if x in NAME)}.")
        elif a98[0] is None:
            notes.append("There is no 1998 figure for this district on comparable boundaries.")
        if c in shared17:
            notes.append(f"The 2017 figure covers {', '.join(NAME[x] for x in shared17[c])} together, which were one district then.")
            p["f"]["cohort"] = {"v": None, "note": f"Counted for {', '.join(NAME[x] for x in shared17[c])} together, one district in 2017."}
        if notes:
            p["f"]["time"]["note"] = " ".join(notes)
        co = p["f"].setdefault("cohort", {})
        co["v"] = [[rnd(x, 1) for x in s] for s in cohort(c)]
        if any(abs(a - b) > 25 for s in co["v"] for a, b in zip(s, s[1:]) if a is not None and b is not None):
            co["note"] = (co.get("note", "") + " The published counts jump from one age group to the next here, so read the overall level, not the steps.").strip()
        p["f"]["age"] = {"v": [[rnd(x, 1) for x in s] for s in by_age(c)]}
    lo, hi = min(codes, key=lambda c: rate[(c, 2023, "all")]), max(codes, key=lambda c: rate[(c, 2023, "all")])
    N = lambda y, s: rate[("PK", y, s)]
    nat17 = {s: r17("PK", "10 AND ABOVE", s) for s in ("all", "male", "female")}
    return dict(
        desc=f"Pakistan’s literacy rate was {n(N(2023, 'all'), 2)}% in the 2023 census, for people aged 10 and over: {n(N(2023, 'male'), 2)}% of males and {n(N(2023, 'female'), 2)}% of females. "
             f"By district it runs from {rate[(lo, 2023, 'all')]:.0f}% in {NAME[lo]} to {rate[(hi, 2023, 'all')]:.0f}% in {NAME[hi]}.",
        facts=[["Literacy, 2023", pc(N(2023, "all")), ""], ["Male", pc(N(2023, "male")), ""], ["Female", pc(N(2023, "female")), ""],
               ["Gap", n(N(2023, "male") - N(2023, "female"), 1) + " points", f"{n(nat98['male'] - nat98['female'], 1)} in 1998"]],
        figs=[fig("time", "Literacy over time, ages 10 and over", [1998, 2017, 2023], SEXES,
                  [[nat98[s], nat17[s], N(2023, s)] for s in ("male", "female")], "%", 1, "line", [1998, 2017, 2023], True),
              fig("cohort", "Literacy by year of birth, counted in 2017", cohorts, SEXES, cohort("PK"), "%", 1, "line", compare=True,
                  note="Year of birth is 2017 less the age given, so it is approximate. Some of the oldest learned to read as adults, and people who can read may live longer."),
              fig("age", "Literacy by age, counted in 2023", [a.replace(" - ", "–").replace(">60", "Over 60") for a in ages], SEXES, by_age("PK"), "%", 1, "bar", compare=True)],
        places=P, map=dict(cap="Literacy rate, ages 10 and over, 2023", v={c: rate[(c, 2023, "all")] for c in codes}, breaks=[30, 45, 60, 75], dp=1, unit="%"),
        tables=[("Literacy by province, ages 10 and over, 2023", ["Province", "All", "Male", "Female"],
                 [[p] + [pc(rate[(p, 2023, s)], 2) for s in ("all", "male", "female")] for p in ORDER])],
        dtable=("Literacy by district, ages 10 and over, 2023", ["All", "Male", "Female"],
                {c: [pc(rate[(c, 2023, s)]) for s in ("all", "male", "female")] for c in sorted(codes, key=lambda c: -rate[(c, 2023, "all")])}),
        links=[("/places.html?lv=district&g=literacy&i=literacy_ratio_all", "Map: literacy by district and tehsil"),
               ("/datasets/census-panel-2023/", "Download: Census 2023"), ("/datasets/census-panel-2017/", "Download: Census 2017"), ("/datasets/census-panel-1998/", "Download: Census 1998")],
        source="Pakistan Bureau of Statistics: Census 2023 tables 12 and 13, Census 2017 table 12, and the 1998 District at a Glance tables. The 1998 national rate leaves out the former tribal areas, as PBS’s does. "
               "The censuses exclude Azad Jammu and Kashmir and Gilgit-Baltistan. Household surveys give different national rates because they ask a sample, in other years.")


SHARED = "One survey figure for the district before it was divided, shown for each part."


def province(c):
    p = BY[c]["province"]
    return "Islamabad" if p == "Islamabad Capital Territory" else p


def panel(tab, inds, where="locality='all'", sexes=("male", "female")):
    """{(code or 'PK' or province, column, indicator, sex, locality): value}, country and provinces summed from districts."""
    out = {}
    for c, col, ind, sx, loc, v in q(f"""select map_key, coalesce(col_label,''), indicator, sex, locality, value from {t('census_panel_2023')} where table_id='{tab}' and unit_type='district'
            and {where} and sex in {tuple(sexes) + ('',)} and indicator in {tuple(inds) + ('',)}"""):
        k = (col.replace("AGE BRACKETS / ", "").replace("EDUCATIONAL ATTAINMENT / ", ""), ind, sx, loc)
        for who in (c, "PK", province(c)):
            out[(who,) + k] = out.get((who,) + k, 0) + (v or 0)
    return out


def measures(group, inds):
    """{indicator: {code: (value, shared?)}} and the same by footprint, for averages that count each survey figure once."""
    rows = q(f"select map_key, indicator, value from {t('place_indicators')} where level='district' and group_key='{group}' and value is not null")
    return {i: spread([(mk, v) for mk, k, v in rows if k == i]) for i in inds}, {i: [(mk.split(), v) for mk, k, v in rows if k == i] for i in inds}


def weighted(foot, w, keep=lambda c: True):
    """Average of survey figures, each footprint once, weighted by w[code]."""
    num = den = 0
    for cs, v in foot:
        k = sum(w.get(c) or 0 for c in cs if c in BY and keep(c))
        num, den = num + v * k, den + k
    return num / den if den else None


def education():
    L = literacy()
    SX = ("male", "female")
    levels = ["Enrolment Primary", "Enrolment Middle", "Enrolment Matric", "Enrolment Intermidiate", "Enrolment Graduation above"]
    B = panel("13b", levels + ["Population"], "locality in ('all','rural','urban')")
    enrolled = lambda c, a, s, loc="all": div(sum(B.get((c, a, l, s, loc), 0) for l in levels), B.get((c, a, "Population", s, loc)))
    both = lambda c, a="5-16": div(sum(B.get((c, a, l, s, "all"), 0) for l in levels for s in SX), sum(B.get((c, a, "Population", s, "all"), 0) for s in SX))
    ages = ["6-10", "11-13", "14-15"]
    by_age = lambda c: [[enrolled(c, a, s) for a in ages] for s in SX]
    places = [("Towns and cities", "urban"), ("Rural areas", "rural")]
    by_place = lambda c: [[enrolled(c, "5-16", s, loc) for _, loc in places] for s in SX]
    O = panel("12", ["Never to School (5-16)", "Drop Out (5 - 16)", "Out of School Children (5-16)"] + levels)
    why = ["Never to School (5-16)", "Drop Out (5 - 16)"]
    by_why = lambda c: [[div(O.get((c, "", k, s, "all")), B.get((c, "5-16", "Population", s, "all"))) for k in why] for s in SX]
    pupils = lambda c: [[O.get((c, "", k, s, "all")) for k in levels] for s in SX]
    oos = lambda c: sum(O.get((c, "", "Out of School Children (5-16)", s, "all"), 0) for s in SX)
    for s in SX:      # PBS's own split: never went + dropped out = out of school
        assert abs(sum(O[("PK", "", k, s, "all")] for k in why) - O[("PK", "", "Out of School Children (5-16)", s, "all")]) < 1
    # highest level reached, adults 25 and over; and matric or more by age
    adult = ["25 -- 29", "30 -- 34", "35 -- 39", "40 & ABOVE"]
    bands = ["20 -- 24"] + adult
    A = panel("13", bands)
    steps = [("Never went to school", ["NEVER ATTENDED"]), ("Left before finishing primary", ["BELOW PRIMARY"]), ("Primary", ["PRIMARY"]), ("Middle", ["MIDDLE"]), ("Matric", ["MATRIC"]),
             ("Intermediate", ["INTERMEDIATE"]), ("Degree or higher", ["GRADUATE (2 YEARS)", "GRADUATE (4 YEARS)", "MASTERS", "M.Phil / Ph.D"]), ("Diploma or other", ["DIPLOMA / CERTIFICATE", "OTHERS"])]
    matric = ["MATRIC", "INTERMEDIATE", "GRADUATE (2 YEARS)", "GRADUATE (4 YEARS)", "MASTERS", "M.Phil / Ph.D"]
    got = lambda c, cols, bs, s: div(sum(A.get((c, k, b, s, "all"), 0) for k in cols for b in bs), sum(A.get((c, "TOTAL", b, s, "all"), 0) for b in bs))
    by_level = lambda c: [[got(c, ks, adult, s) for _, ks in steps] for s in SX]
    by_gen = lambda c: [[got(c, matric, [b], s) for b in reversed(bands)] for s in SX]
    for s in SX:
        assert abs(sum(by_level("PK")[SX.index(s)]) - 100) < 0.1, "levels do not add to everyone"
    kids = {c: sum(B[(c, "5-16", "Population", s, "all")] for s in SX) for c in BY if (c, "5-16", "Population", "male", "all") in B}
    S, SF = measures("pslmEducation", ["pct_govt_school", "pct_private_school"])
    kinds = [("Government school", "pct_govt_school"), ("Private school", "pct_private_school")]
    # Punjab is left out: the layer grades its school positions as approximate, good for the gap between boys and girls and not for a distance
    dist = {(r, s): v for r, s, v in q(f"select region, sex, median_km from {t('school_distance_stats')} where geography_type='region' and level='middle'")}
    near = [("Khyber Pakhtunkhwa, settled districts", "KP (settled)"), ("Sindh", "Sindh"), ("Balochistan", "Balochistan"), ("Gilgit-Baltistan", "Gilgit-Baltistan")]
    codes = [c for c in kids if SLUG[c] in L["places"]]
    G, Y = {c: enrolled(c, "5-16", "female") for c in codes}, {c: enrolled(c, "5-16", "male") for c in codes}
    T = {c: both(c) for c in codes}
    rg, ry = ranks(G), ranks(Y)
    P = L["places"]
    for c in codes:
        p = P[SLUG[c]]
        r = lambda vs, d=1: [[rnd(x, d) for x in v] for v in vs]
        p["k"] = [p["k"][0], ["Girls in school, ages 5 to 16", pc(G[c]), rg[c]], ["Boys in school, ages 5 to 16", pc(Y[c]), ry[c]], ["Children out of school", n(oos(c)), "ages 5 to 16"]]
        rural = B.get((c, "5-16", "Population", "male", "rural")), B.get((c, "5-16", "Population", "male", "urban"))
        p["f"].update(enrol={"v": r(by_age(c))}, place={"v": r(by_place(c))}, why={"v": r(by_why(c))}, pupils={"v": r(pupils(c), 0)}, level={"v": r(by_level(c))}, gen={"v": r(by_gen(c))})
        if not all(rural):
            p["f"]["place"]["note"] = "The census counts this whole district as " + ("urban." if not rural[0] else "rural.")
        if c in S["pct_govt_school"]:
            p["f"]["school"] = {"v": [[rnd(S[k][c][0], 1) for _, k in kinds]], **({"note": SHARED} if S["pct_govt_school"][c][1] else {})}
    figs = {f["id"]: f for f in L["figs"]}
    lit = figs["time"]["v"]
    N = {f: v for f, v, _ in L["facts"]}
    never = [x[0] for x in by_why("PK")]
    young, old = by_gen("PK")[1][-1], by_gen("PK")[1][0]
    fem = {p: [L["tables"][0][2][i][j] for j in (1, 2, 3)] for i, p in enumerate(ORDER)}
    more = [fig("enrol", "Children enrolled in school, by age, 2023", ["6–10", "11–13", "14–15"], SEXES, by_age("PK"), "%", 1, "bar", compare=True),
            fig("place", "Children enrolled, ages 5 to 16, town and country, 2023", [a for a, _ in places], SEXES, by_place("PK"), "%", 1, "bar", compare=True),
            fig("why", "Children out of school, share of all aged 5 to 16, 2023", ["Never went", "Dropped out"], SEXES, by_why("PK"), "%", 1, "bar", compare=True),
            fig("pupils", "Pupils and students at each level, 2023", ["Primary", "Middle", "Matric", "Inter", "Degree"], SEXES, pupils("PK"), "", 0, "bar", note="People of any age who were enrolled when the census was taken."),
            fig("level", "Highest level reached, adults 25 and over, 2023", [a for a, _ in steps], SEXES, by_level("PK"), "%", 1, "hbar", compare=True),
            fig("gen", "Adults with matric or more, by age, 2023", [b.replace(" -- ", "–").replace("40 & ABOVE", "40+") for b in reversed(bands)], SEXES, by_gen("PK"), "%", 1, "bar", compare=True),
            fig("school", "Where pupils go to school, 2019-20", [a for a, _ in kinds], ["Share of pupils"], [[weighted(SF[k], kids) for _, k in kinds]], "%", 1, "hbar", compare=True,
                note="Pakistan is the average of districts in the four provinces and Islamabad, weighted by children. The rest go to other kinds of school."),
            fig("dist", "Typical distance to the nearest government middle school", [a for a, _ in near], ["Boys’ school", "Girls’ school"], [[dist[(r, s)] for _, r in near] for s in ("boys", "girls")], " km", 1, "hbar",
                who="Half of people live nearer than this", note="Straight line, so the walk is longer. Punjab is left out because its school positions are approximate; there, boys’ and girls’ schools are about equally near.")]
    figs.update({f["id"]: f for f in more})
    prov = [[p, fem[p][0], fem[p][1], fem[p][2], pc(enrolled(p, "5-16", "male")), pc(enrolled(p, "5-16", "female")), n(oos(p))] for p in ORDER]
    total = oos("PK")
    lmap = dict(L["map"])
    lo, hi = min(codes, key=lambda c: G[c]), max(codes, key=lambda c: G[c])
    return dict(
        desc=f"Pakistan’s literacy rate was {N['Literacy, 2023']} in the 2023 census: {N['Male']} of males and {N['Female']} of females. {n(total / 1e6, 1)} million children aged 5 to 16 were out of school. "
             f"Enrolment, literacy and how far people got, by district.",
        facts=[["Literacy, ages 10 and over", N["Literacy, 2023"], f"{N['Male']} male, {N['Female']} female"], ["Girls in school, ages 5 to 16", pc(enrolled("PK", "5-16", "female")), ""],
               ["Boys in school, ages 5 to 16", pc(enrolled("PK", "5-16", "male")), ""], ["Children out of school", n(total / 1e6, 1) + " million", "ages 5 to 16"]],
        figs=list(figs.values()), places=P,
        map=dict(cap="Children enrolled in school, ages 5 to 16, 2023", v=T, breaks=[35, 50, 65, 80], dp=1, unit="%"),
        sections=[
            ("school", "Children in school", f"Of every 100 girls aged 5 to 16, {never[1]:.0f} had never been to school in 2023, against {never[0]:.0f} of every 100 boys. Girls’ enrolment runs from {G[lo]:.0f}% in {NAME[lo]} to {G[hi]:.0f}% in {NAME[hi]}.",
             ["enrol", "map", "place", "why", "pupils"]),
            ("literacy", "Literacy", f"The gap between men and women has narrowed from {lit[0][0] - lit[1][0]:.0f} points in 1998 to {lit[0][-1] - lit[1][-1]:.0f} in 2023, and it is smallest among the young.", ["time", lmap, "cohort", "age"]),
            ("attainment", "How far people got", f"{young:.0f}% of women aged 20 to 24 have matric or more, against {old:.0f}% of women of 40 and over.", ["level", "gen"]),
            ("schools", "Schools", "Most pupils go to government schools. In all four areas measured here, the nearest government middle school for girls is further away than the one for boys.", ["school", "dist"])],
        tables=[("Education by province, 2023", ["Province", "Literacy", "Male", "Female", "Boys in school", "Girls in school", "Children out of school"], prov)],
        dtable=("Education by district, 2023", ["Literacy", "Male", "Female", "Boys in school", "Girls in school", "Children out of school"],
                {c: v + [pc(Y[c]), pc(G[c]), n(oos(c))] for c, v in L["dtable"][2].items() if c in Y}),
        links=[("/places.html?lv=district&g=literacy&i=literacy_ratio_all", "Map: literacy by district and tehsil"), ("/places.html?lv=district&g=censusSchooling&i=in_school_5_16_female", "Map: girls in school"),
               ("/datasets/census-panel-2023/", "Download: Census 2023"), ("/datasets/census-panel-2017/", "Download: Census 2017"), ("/datasets/census-panel-1998/", "Download: Census 1998"),
               ("/datasets/census-enrolment-5-16-by-sex/", "Download: enrolment by district"), ("/datasets/schools-pk/", "Download: government schools"), ("/datasets/school-distance-stats/", "Download: distance to school")],
        source="Pakistan Bureau of Statistics: Census 2023 tables 12 and 13, Census 2017 table 12, the 1998 District at a Glance tables, and the 2019-20 living standards survey for the kind of school. "
               "Distances: Pakistan Data Atlas, from provincial school lists and WorldPop 2020. The 1998 national literacy rate leaves out the former tribal areas, as PBS’s does. "
               "Enrolled is the count at each level over all children of that age; about 1 child in 100 is counted neither as enrolled nor as out of school. Census figures exclude Azad Jammu and Kashmir and Gilgit-Baltistan. "
               "Household surveys give different national rates because they ask a sample, in other years.")


MICS_ROUND = {"Punjab": "2017-18", "Sindh": "2018-19", "Khyber Pakhtunkhwa": "2019", "Balochistan": "2019-20", "Azad Jammu & Kashmir": "2020-21", "Gilgit-Baltistan": "2016-17", "Islamabad": "2017-18"}


def health():
    kids = dict(q(f"select map_key, value from {t('census_panel_2023')} where table_id='4' and unit_type='district' and locality='all' and sex='all' and indicator='00 -- 04'"))
    M, F = {}, {}
    # Islamabad never had a MICS; it is a reporting area of its own in the 2017-18 Demographic and Health Survey
    for g, ours, theirs, dhs in [("micsNutrition", ["stunting", "underweight", "wasting"], "dhsNutrition", ["stunting", "underweight", "wasting"]),
                                 ("micsMaternal", ["anc4", "skilled_attendance", "inst_delivery"], "dhsMaternal", ["anc4", "sba", "facility"]),
                                 ("micsWomen", ["cpr_any", "mcpr"], "dhsFamilyPlanning", ["cpr_any", "cpr_modern"])]:
        m, f = measures(g, ours)
        d, _ = measures(theirs, dhs)
        for a, b in zip(ours, dhs):
            assert "128" not in m[a]
            M[a], F[a] = dict(m[a]), list(f[a])
            M[a]["128"] = d[b]["128"]
            F[a].append((["128"], d[b]["128"][0]))
    nat = {k: weighted(F[k], kids) for k in F}
    by_prov = lambda k, p: weighted(F[k], kids, lambda c: province(c) == p)
    nut = [("Stunted: short for their age", "stunting"), ("Underweight", "underweight"), ("Wasted: thin for their height", "wasting")]
    mat = [("Four or more check-ups in pregnancy", "anc4"), ("Skilled attendant at the birth", "skilled_attendance"), ("Birth in a health facility", "inst_delivery")]
    plan = [("Any method", "cpr_any"), ("Modern method", "mcpr")]
    W = {k: dict(q(f"select year, value from {t('wdi_comparators')} where country_code='PAK' and indicator='{i}' and value is not null order by 1"))
         for k, i in (("mort", "SH.DYN.MORT"), ("life", "SP.DYN.LE00.IN"), ("births", "SP.DYN.TFRT.IN"))}
    line = lambda id, cap, name, k, dp, note: fig(id, cap, list(W[k]), [name], [list(W[k].values())], "", dp, "line", list(W[k]), note=note)
    # travel time: one row per footprint, weighted by the people in it
    cols = [f"{a}_pct_pop_gt{m}" for a in ("wal", "mot") for m in (30, 60, 120)]
    got = q(f"select p.map_key, h.pop_2020, {', '.join('h.' + c for c in cols)} from (select distinct map_key, source_key from {t('place_indicators')} where level='district' "
            f"and group_key='healthAccessDistrict') p join {t('health_access_district')} h on h.district_key=p.source_key")
    assert len(got) == q(f"select count(*) from {t('health_access_district')}")[0][0], "a district's travel time is not on the map"
    TT = {k: spread([(r[0], r[2 + i]) for r in got]) for i, k in enumerate(cols)}
    far = lambda k: sum(r[2 + cols.index(k)] * r[1] for r in got) / sum(r[1] for r in got)
    mins = [30, 60, 120]
    H, HF = measures("pslmHealth", ["pct_govt_facility", "pct_private_facility", "pct_sought_treatment", "morbidity_rate"])
    pop = census23("1", "POPULATION-2023 / ALL SEXES")
    groups = ["Hospital", "Primary care", "Clinic", "Mother and child", "Laboratory and diagnostics", "Traditional medicine"]
    names = ["Hospitals", "Basic health units, dispensaries and health centres", "Clinics and doctors", "Mother and child centres", "Laboratories", "Traditional medicine"]
    C = {}
    for c, g, k in q(f"select district_code, care_group, count(*) from {t('health_facilities_pk')} where in_care_layer group by 1,2"):
        for who in (c, "PK"):
            C[(who, g)] = C.get((who, g), 0) + k
    counts = lambda c: [[C.get((c, g), 0) for g in groups]]
    kinds = [("Seeing", "Seeing"), ("Hearing", "Hearing"), ("Walking or climbing", "Walking/ Climbing"), ("Remembering or focusing", "Memorization/ Focus"), ("Washing or dressing", "Self care etc"), ("Communicating", "Communication")]
    D = panel("16", [k for _, k in kinds] + ["Functional limitation", "Population"])
    limits = lambda c: [[div(D.get((c, "", k, s, "all")), D.get((c, "", "Population", s, "all"))) for _, k in kinds] for s in ("male", "female")]
    any_ = lambda c: div(sum(D[(c, "", "Functional limitation", s, "all")] for s in ("male", "female")), sum(D[(c, "", "Population", s, "all")] for s in ("male", "female")))
    ages = ["0-4", "5-9", "10-12", "13-14", "15-24", "25-40", "41-60", ">60"]
    DA = panel("17", ["Functional limitation", "Population"], sexes=("all",))
    lim_age = lambda c: [[div(DA.get((c, a, "Functional limitation", "all", "all")), DA.get((c, a, "Population", "all", "all"))) for a in ages]]
    codes = [c for c in BY if c in M["stunting"] or c in TT["wal_pct_pop_gt60"]]
    P = places_from(codes)
    rw = ranks({c: TT["wal_pct_pop_gt60"][c][0] for c in codes if c in TT["wal_pct_pop_gt60"]})
    for c in codes:
        p = P[SLUG[c]]
        when = MICS_ROUND[province(c)]
        get = lambda k: M[k].get(c, (None, False))
        if get("stunting")[0] is not None:
            p["k"] += [["Children under 5 who are stunted", pc(get("stunting")[0]), f"survey of {when}"], ["Births in a health facility", pc(get("inst_delivery")[0]), f"survey of {when}"]]
        if c in TT["wal_pct_pop_gt60"]:
            p["k"].append(["Over an hour’s walk from care", pc(TT["wal_pct_pop_gt60"][c][0]), rw[c]])
        if (c, "", "Population", "male", "all") in D:
            p["k"].append(["Living with a functional limitation", pc(any_(c)), "2023 census"])
        for id, items in (("nut", nut), ("mat", mat), ("plan", plan)):
            v = [rnd(get(k)[0], 1) for _, k in items]
            if any(x is not None for x in v):
                src = "Demographic and Health Survey" if c == "128" else "MICS"
                note = f"{src} {when}." + (" " + SHARED if get(items[0][1])[1] else "")
                if id == "nut" and v[2] is not None and v[2] > 30:
                    note += " The wasting figure is far above any other district’s, so treat it with caution."
                if id == "nut" and province(c) == "Balochistan" and v[0] < 15:
                    note += " The stunting figure is far below every neighbouring district’s, so treat it with caution."
                p["f"][id] = {"v": [v], "note": note}
        if c in TT["wal_pct_pop_gt60"]:
            p["f"]["far"] = {"v": [[TT[f"{a}_pct_pop_gt{m}"][c][0] for m in mins] for a in ("wal", "mot")]}
            if TT["wal_pct_pop_gt60"][c][1]:
                p["f"]["far"]["note"] = "One figure for the district before it was divided, shown for each part."
        p["f"]["fac"] = {"v": counts(c)}
        if c in H["pct_govt_facility"]:
            p["f"]["where"] = {"v": [[rnd(H[k][c][0], 1) for k in ("pct_govt_facility", "pct_private_facility")]], **({"note": SHARED} if H["pct_govt_facility"][c][1] else {})}
        if (c, "", "Population", "male", "all") in D:
            p["f"]["limit"] = {"v": [[rnd(x, 1) for x in s] for s in limits(c)]}
            p["f"]["limage"] = {"v": [[rnd(x, 1) for x in s] for s in lim_age(c)]}
    six = ["Punjab", "Sindh", "Khyber Pakhtunkhwa", "Balochistan", "Islamabad"]
    lab = [f"{p}, {MICS_ROUND[p]}" for p in six]
    y = {k: max(W[k]) for k in W}
    st = {c: v[0] for c, v in M["stunting"].items()}
    avg = "Pakistan is the average of the districts surveyed in the four provinces and Islamabad between 2017 and 2020, weighted by children under five."
    walk = {c: v[0] for c, v in TT["wal_pct_pop_gt60"].items()}
    dist_rows = [c for c in codes if c in st]
    return dict(
        desc=f"{n(W['mort'][y['mort']], 0)} of every 1,000 children born in Pakistan die before they are five ({y['mort']}), and about {nat['stunting']:.0f}% of under-fives are stunted. Nutrition, births, access to care and disability, by district.",
        facts=[["Deaths before age five", n(W["mort"][y["mort"]], 0), f"per 1,000 births, {y['mort']}"], ["Life expectancy", n(W["life"][y["life"]], 1) + " years", str(y["life"])],
               ["Children under 5 who are stunted", pc(nat["stunting"], 0), "surveys of 2017 to 2020"], ["Births in a health facility", pc(nat["inst_delivery"], 0), "surveys of 2017 to 2020"]],
        figs=[line("mort", "Deaths before age five, per 1,000 births", "Deaths per 1,000 births", "mort", 0, "United Nations estimate. National only."),
              line("life", "Life expectancy at birth, years", "Years", "life", 1, "United Nations estimate. National only. The dips are the 1971 war, the 2005 earthquake and Covid-19."),
              fig("nut", "Children under five who are malnourished", [a for a, _ in nut], ["Share of children"], [[nat[k] for _, k in nut]], "%", 1, "hbar", compare=True, note=avg),
              fig("nutprov", "Children under five who are stunted, by province", lab, ["Share of children"], [[by_prov("stunting", p) for p in six]], "%", 1, "hbar", who="Year of each survey beside the name"),
              fig("mat", "Care in pregnancy and at birth, share of births", [a for a, _ in mat], ["Share of births"], [[nat[k] for _, k in mat]], "%", 1, "hbar", compare=True, note=avg),
              fig("matprov", "Births in a health facility, by province", lab, ["Share of births"], [[by_prov("inst_delivery", p) for p in six]], "%", 1, "hbar", who="Year of each survey beside the name"),
              fig("plan", "Married women using contraception", [a for a, _ in plan], ["Share of women"], [[nat[k] for _, k in plan]], "%", 1, "hbar", compare=True, note=avg),
              line("births", "Births per woman", "Births per woman", "births", 1, "United Nations estimate. National only."),
              fig("far", "People living far from a hospital or clinic", ["Over 30 minutes", "Over 1 hour", "Over 2 hours"], ["On foot", "By car or motorbike"], [[far(f"{a}_pct_pop_gt{m}") for m in mins] for a in ("wal", "mot")], "%", 1, "bar", compare=True,
                  note="Modelled from roads, land and the facilities on OpenStreetMap and Google Maps. It shows how near a building is, not whether it is staffed."),
              fig("where", "Where people went when ill, 2019-20", ["Government", "Private"], ["Share of those treated"], [[weighted(HF[k], pop) for k in ("pct_govt_facility", "pct_private_facility")]], "%", 1, "hbar", compare=True,
                  note="Pakistan is the average of districts in the four provinces and Islamabad, weighted by population. The rest went elsewhere."),
              fig("fac", "Mapped health facilities, 2017", names, ["Facilities"], counts("PK"), "", 0, "hbar",
                  note="A 2017 list by ALHASAN Systems, public and private. It is not complete: official counts of basic health units and dispensaries are higher."),
              fig("limit", "People with a functional limitation, by kind, 2023", [a for a, _ in kinds], SEXES, limits("PK"), "%", 1, "hbar", compare=True, note="A person can have more than one."),
              fig("limage", "People with any functional limitation, by age, 2023", [a.replace("-", "–").replace(">60", "60+") for a in ages], ["Share of people"], lim_age("PK"), "%", 1, "bar", compare=True)],
        places=P, map=dict(cap="Children under five who are stunted, latest survey", v=st, breaks=[25, 35, 45, 55], dp=1, unit="%"),
        sections=[
            ("survival", "Survival", f"Deaths before age five have fallen from {n(W['mort'][1990], 0)} per 1,000 births in 1990 to {n(W['mort'][y['mort']], 0)} in {y['mort']}. Life expectancy has risen from {n(W['life'][1990], 0)} to {n(W['life'][y['life']], 0)} years.", ["mort", "life"]),
            ("nutrition", "Children’s nutrition", f"Stunting means a child has been short of food, or often ill, for a long time. It affects about {by_prov('stunting', 'Punjab'):.0f}% of under-fives in Punjab and {by_prov('stunting', 'Balochistan'):.0f}% in Balochistan, and {sum(v > 50 for v in st.values())} of the {len(st)} districts have more than half.", ["nut", "map", "nutprov"]),
            ("births", "Mothers and births", f"About {nat['inst_delivery']:.0f}% of births are in a health facility, from {by_prov('inst_delivery', 'Balochistan'):.0f}% in Balochistan to {by_prov('inst_delivery', 'Islamabad'):.0f}% in Islamabad.", ["mat", "matprov", "plan", "births"]),
            ("care", "Reaching care", f"{far('wal_pct_pop_gt60'):.0f}% of people live more than an hour’s walk from a mapped hospital or clinic. With a car or motorbike it is {far('mot_pct_pop_gt60'):.0f}%.",
             ["far", dict(cap="People more than an hour’s walk from care", v=walk, breaks=[20, 40, 60, 80], dp=0, unit="%"), "where", "fac"]),
            ("disability", "Disability", f"{any_('PK'):.1f}% of people told the 2023 census they had difficulty with at least one everyday function.", ["limit", "limage"])],
        tables=[("Mothers and children by province", ["Province", "Survey", "Stunted", "Wasted", "Births in a facility", "Skilled attendant", "Contraception"],
                 [[p, MICS_ROUND[p]] + [pc(by_prov(k, p)) for k in ("stunting", "wasting", "inst_delivery", "skilled_attendance", "cpr_any")] for p in six])],
        dtable=("Health by district", ["Survey", "Stunted", "Births in a facility", "Over an hour’s walk from care"],
                {c: [MICS_ROUND[province(c)], pc(st[c]), pc(M["inst_delivery"].get(c, (None,))[0]), pc(walk.get(c))] for c in sorted(dist_rows, key=lambda c: -st[c])}),
        links=[("/places.html?lv=district&g=micsNutrition&i=stunting", "Map: stunting and other health measures"), ("/places.html?lv=district&g=healthAccessDistrict&i=wal_popw_median", "Map: travel time to care"),
               ("/datasets/place-indicators/", "Download: survey figures by district"), ("/datasets/health-access-district/", "Download: travel time by district"), ("/datasets/health-facilities-pk/", "Download: health facilities"),
               ("/datasets/census-panel-2023/", "Download: Census 2023, disability")],
        source="District survey figures: Multiple Indicator Cluster Surveys by the provincial statistics bureaus and UNICEF, each province’s latest round with district results (Gilgit-Baltistan 2016-17 to Azad Jammu and Kashmir 2020-21); "
               "Islamabad from the 2017-18 Demographic and Health Survey. The rounds are up to four years apart, so compare districts within a province before comparing across. They are survey estimates: read small differences as ties. "
               "Treatment when ill: Pakistan Bureau of Statistics, living standards survey 2019-20. Travel time: Malaria Atlas Project and WorldPop 2020. Disability: Census 2023, tables 16 and 17. National lines: World Bank, World Development Indicators. "
               "Child vaccination is left out because the surveys held here are too small to give it by district.")


def work():
    K = ("Employed", "Population")
    E = {(s, k): census23("14", k, s) for s in ("all", "male", "female") for k in K}
    share = {s: {c: div(E[(s, "Employed")][c], E[(s, "Population")][c]) for c in E[("all", "Employed")]} for s in ("all", "male", "female")}
    nat = {s: div(sum(E[(s, "Employed")].values()), sum(E[(s, "Population")].values())) for s in share}
    ages = ["10-12", "13-14", "15-24", "25-40", "41-60", ">60"]
    G = {}
    for c, col, ind, sx, v in q(f"""select map_key, col_label, indicator, sex, value from {t('census_panel_2023')} where table_id='15' and unit_type='district' and locality='all'
            and indicator in ('Employed','Population')"""):
        k = (col.replace("AGE BRACKETS / ", ""), sx, ind)
        G[(c,) + k] = v
        G[("PK",) + k] = G.get(("PK",) + k, 0) + (v or 0)
    has_sex = any(k[2] == "male" for k in G)
    sx = ("male", "female") if has_sex else ("all",)
    by_age = lambda c: [[div(G.get((c, a, s, "Employed")), G.get((c, a, s, "Population"))) for a in ages] for s in sx]
    kinds = [("Paid employee", ["Paid Employee"]), ("Own account, farming", ["Own Account (Agri)"]), ("Own account, other", ["Own Account (Non-A)"]),
             ("Unpaid family helper, farming", ["Unpaid F.Helper (agri)"]), ("Unpaid family helper, other", ["Unpaid F.Helper (Non-A)"]), ("Employer", ["Employer"])]
    T = {(s, k): census23("14", k, s) for s in ("male", "female") for _, ks in kinds for k in ks}
    def types(c):
        get = (lambda s, k: sum(x or 0 for x in T[(s, k)].values())) if c == "PK" else (lambda s, k: T[(s, k)].get(c) or 0)
        out = []
        for s in ("male", "female"):
            tot = sum(get(s, k) for _, ks in kinds for k in ks)
            out.append([div(sum(get(s, k) for k in ks), tot) for _, ks in kinds])
        return out
    rk = {s: ranks(share[s]) for s in share}
    P = places_from(share["all"])
    for c in share["all"]:
        ty = types(c)
        P[SLUG[c]] = {"k": [["In work, ages 10 and over", pc(share["all"][c]), rk["all"][c]], ["Men and boys", pc(share["male"][c]), rk["male"][c]],
                            ["Women and girls", pc(share["female"][c]), rk["female"][c]], ["People in work", n(E[("all", "Employed")][c]), ""]],
                      "f": {"age": {"v": [[rnd(x, 1) for x in s] for s in by_age(c)]}, "type": {"v": [[rnd(x, 1) for x in s] for s in ty]}}}
    wdi = q(f"select year, max(value) filter (where indicator='SL.TLF.CACT.FE.ZS') from {t('wdi_comparators')} where country_code='PAK' group by 1 having max(value) filter (where indicator='SL.TLF.CACT.FE.ZS') is not null order by 1")
    return dict(
        desc=f"{n(nat['all'], 1)}% of people aged 10 and over were in work at Pakistan’s 2023 census: {n(nat['male'], 1)}% of males and {n(nat['female'], 1)}% of females, counting unpaid help on the family farm or business.",
        facts=[["In work, ages 10 and over", pc(nat["all"]), ""], ["Men and boys", pc(nat["male"]), ""], ["Women and girls", pc(nat["female"]), ""],
               ["People in work", n(sum(E[("all", "Employed")].values()) / 1e6, 1) + " million", ""]],
        figs=[fig("age", "Share in work by age, 2023", [a.replace("-", "–").replace(">60", "Over 60") for a in ages], SEXES if has_sex else ["In work"], by_age("PK"), "%", 1, "bar", compare=True),
              fig("type", "Kind of work, share of those in work, 2023", [k for k, _ in kinds], SEXES, types("PK"), "%", 1, "hbar", compare=True),
              fig("women", "Women in the labour force, ages 15 and over", [y for y, _ in wdi], ["Women"], [[v for _, v in wdi]], "%", 1, "line", [y for y, _ in wdi],
                  note="International Labour Organization estimate, modelled. National only.")],
        places=P, map=dict(cap="Share in work, ages 10 and over, 2023", v=share["all"], breaks=[30, 35, 40, 45], dp=1, unit="%"), tables=[],
        dtable=("Share in work by district, ages 10 and over, 2023", ["All", "Male", "Female"],
                {c: [pc(share[s][c]) for s in ("all", "male", "female")] for c in sorted(share["all"], key=lambda c: -share["all"][c])}),
        links=[("/places.html?lv=district&g=employment&i=employment_ratio", "Map: work by district"), ("/datasets/census-panel-2023/", "Download: Census 2023 tables"),
               ("/datasets/econ-census-2023-district/", "Download: workplaces and staff by district")],
        source="Pakistan Bureau of Statistics, Census 2023, tables 14 and 15; World Bank, World Development Indicators. There is no district trend here on purpose: the 2017 census put different "
               "questions about work, so the two counts cannot be compared. Unemployment is left out for the same reason; the Labour Force Survey is the source for it.")


def poverty():
    rows = q(f"select map_key, indicator, value from {t('place_indicators')} where level='district' and group_key='mpi'")
    I = {}
    for ind in {r[1] for r in rows}:
        I[ind] = spread([(mk, v) for mk, i, v in rows if i == ind])
    low = {c for c, (v, _) in I["low_n"].items() if v}
    pop = census23("1", "POPULATION-2023 / ALL SEXES")
    codes = [c for c in I["H"] if c not in low]
    dims = [("No member with five years’ schooling", "c_schooling"), ("A child out of school", "c_attendance"), ("Solid cooking fuel", "c_cooking_fuel"), ("Inadequate housing", "c_housing"),
            ("Inadequate sanitation", "c_sanitation"), ("No safe drinking water", "c_water"), ("No electricity", "c_electricity")]
    # each footprint counts once, by its 2023 population
    def nat(ind):
        num = den = 0
        for mk, i, v in rows:
            cs = [c for c in mk.split() if c in pop]
            if i == ind and v is not None and cs and cs[0] not in low:
                w = sum(pop[c] for c in cs)
                num += v * w
                den += w
        return num / den
    rk = {k: ranks({c: I[k][c][0] for c in codes}) for k in ("H", "mpi")}
    P = places_from(codes)
    for c in codes:
        shared = I["H"][c][1]
        P[SLUG[c]] = {"k": [["Multidimensionally poor", pc(I["H"][c][0]), "of people, 2019-20"], ["Intensity", pc(I["A"][c][0]), "of deprivations, among the poor"],
                            ["Poverty index", n(I["mpi"][c][0], 3), "0 is none, 1 is total"], ["People surveyed", n(I["n_obs"][c][0]), ""]],
                      "f": {"dep": {"v": [[rnd(I[k].get(c, (None,))[0], 1) for _, k in dims]], **({"note": "One survey figure for the district before it was divided, shown for each part."} if shared else {})}}}
    w = q(f"select year, value from {t('wdi_comparators')} where country_code='PAK' and indicator='SI.POV.DDAY' and value is not null order by 1")
    H = nat("H")
    hi = max(codes, key=lambda c: I["H"][c][0]); lo = min(codes, key=lambda c: I["H"][c][0])
    return dict(
        desc=f"{H:.0f}% of people in the {len({mk for mk, i, v in rows if i == 'H'})} districts surveyed were poor in several ways at once in 2019-20, counting schooling, housing, water, fuel and power. "
             f"The share runs from {I['H'][lo][0]:.0f}% in {NAME[lo]} to {I['H'][hi][0]:.0f}% in {NAME[hi]}.",
        facts=[["Multidimensionally poor", pc(H), "district average, weighted by population"], [f"Living on under $3 a day, {w[-1][0]}", pc(w[-1][1]), "World Bank"]],
        figs=[fig("dep", "Poor and deprived in each, share of people, 2019-20", [a for a, _ in dims], ["Share of people"], [[nat(k) for _, k in dims]], "%", 1, "hbar", compare=True),
              fig("intl", "People living on under $3 a day", [y for y, _ in w], ["Share of people"], [[v for _, v in w]], "%", 1, "line", [y for y, _ in w], note="At 2021 purchasing power. National only.")],
        places=P, map=dict(cap="Multidimensionally poor, share of people, 2019-20", v={c: I["H"][c][0] for c in codes}, breaks=[20, 40, 60, 80], dp=1, unit="%"), tables=[],
        dtable=("Multidimensional poverty by district, 2019-20", ["Poor", "Intensity", "Index"],
                {c: [pc(I["H"][c][0]), pc(I["A"][c][0]), n(I["mpi"][c][0], 3)] for c in sorted(codes, key=lambda c: -I["H"][c][0])}),
        links=[("/places.html?lv=district&g=mpi&i=H", "Map: poverty by district"), ("/datasets/mpi-districts/", "Download: poverty index by district"), ("/methods.html", "How the index is built")],
        source="Computed by Pakistan Data Atlas from the Pakistan Bureau of Statistics’ 2019-20 living standards survey, with the Alkire-Foster method. This is the only round, so there is no district trend. "
               "These are survey estimates: read small differences between districts as ties. Dollar poverty: World Bank.")


def crops():
    C = ["Wheat", "Rice", "Cotton", "Sugarcane", "Maize"]
    R = q(f"select district_code, crop, fy, area_000ha, production_000t, yield_t_per_ha from {t('crops_district_fy')} where crop in {tuple(C)}")
    fys = sorted({r[2] for r in R})
    prod, area, yld, nat = {}, {}, {}, {}
    for c, k, fy, a, p, y in R:
        prod[(c, k, fy)], area[(c, k, fy)], yld[(c, k, fy)] = p, a, y
        if p is not None:
            nat[(k, fy)] = nat.get((k, fy), 0) + p
    fys = [f"{y}-{(y + 1) % 100:02d}" for y in range(int(fys[0][:4]), int(fys[-1][:4]) + 1)]
    x = [int(f[:4]) for f in fys]
    last = {k: max(f for (kk, f) in nat if kk == k) for k in C}
    unit = lambda k: " thousand bales" if k == "Cotton" else " thousand tonnes"
    cap = lambda k: f"{k} harvest, {'thousand bales' if k == 'Cotton' else 'thousand tonnes'}"
    codes = sorted({c for (c, k, f) in prod if c in BY})
    wheat = {c: prod.get((c, "Wheat", last["Wheat"])) for c in codes}
    rk = {k: ranks({c: prod.get((c, k, last[k])) for c in codes}) for k in C}
    P = {}
    for c in codes:
        f = {}
        for k in C:
            v = [rnd(prod.get((c, k, fy)), 1) for fy in fys]
            if any(z for z in v if z):
                f[k.lower()] = {"v": [v]}
        if not f:
            continue
        ks = [[f"{k}, {last[k]}", n(prod[(c, k, last[k])], 1 if prod[(c, k, last[k])] < 100 else 0), f"{unit(k).strip()}, {rk[k][c]}"]
              for k in C if prod.get((c, k, last[k]))]
        if ks:
            P[SLUG[c]] = {"k": ks, "f": f}
    w = last["Wheat"]
    top = max(codes, key=lambda c: wheat[c] or 0)
    return dict(
        desc=f"Pakistan’s districts harvested {n(nat[('Wheat', w)] / 1000, 1)} million tonnes of wheat in {w}, {n(nat[('Rice', last['Rice'])] / 1000, 1)} million of rice and {n(nat[('Cotton', last['Cotton'])] / 1000, 1)} million bales of cotton. "
             f"{NAME[top]} grew the most wheat. District harvests go back to {fys[0]}.",
        facts=[[f"{k}, {last[k]}", n(nat[(k, last[k])] / 1000, 1), "million bales" if k == "Cotton" else "million tonnes"] for k in C],
        figs=[fig(k.lower(), cap(k), fys, [k], [[nat.get((k, fy)) for fy in fys]], unit(k), 0, "line", x) for k in C],
        places=P, map=dict(cap=f"Wheat harvest, thousand tonnes, {w}", v={c: v for c, v in wheat.items() if v is not None}, breaks=[50, 150, 300, 600], dp=0, unit=" thousand tonnes"), tables=[],
        dtable=(f"Harvest by district, thousand tonnes ({w} unless the crop’s latest year is earlier)", [k + (" (bales)" if k == "Cotton" else "") for k in C],
                {c: [n(prod.get((c, k, last[k])), 1) for k in C] for c in sorted(codes, key=lambda c: -(wheat[c] or 0)) if SLUG[c] in P}),
        links=[("/places.html?lv=district&g=crops&i=crop%7C4%7Cproduction_000t", "Map: 108 crops by district"), ("/datasets/crops-district-fy/", "Download: area, harvest and yield by crop and district"),
               ("/datasets/agri-census-2024-district/", "Download: farms and livestock by district")],
        source="Pakistan Bureau of Statistics, district crop estimates from the provincial crop reporting services. National lines are the sum of the districts. Cotton is in bales of 170 kg. The newest districts are still counted with the "
               "district they came from, and Azad Jammu and Kashmir and Gilgit-Baltistan are not covered. A gap in a line is a year the source does not give.")


# ── economy ─────────────────────────────────────────────────────────────────

def gdp():
    g = q(f"select fy, fy_end, gdp_growth_pct, agriculture_growth_pct, industry_growth_pct, services_growth_pct from {t('gdp_growth')} order by fy_end")
    usd = q(f"select year, value/1e9 from {t('wdi_comparators')} where country_code='PAK' and indicator='NY.GDP.MKTP.CD' and value is not null order by year")
    pcap = q(f"select year, value from {t('wdi_comparators')} where country_code='PAK' and indicator='NY.GDP.PCAP.KD' and value is not null order by year")
    l, p = g[-1], g[-2]
    fy = [r[0] for r in g]
    rec = g[-26:]
    return dict(
        desc=f"Pakistan’s GDP grew {n(l[2], 2)}% in {l[0]}, after {n(p[2], 2)}% in {p[0]}, and was worth ${usd[-1][1]:.0f} billion in {usd[-1][0]}. Growth by sector for every year since {g[0][0]}.",
        facts=[[f"Growth, {l[0]}", pc(l[2], 2), "provisional"], ["Agriculture", pc(l[3], 2), ""], ["Industry", pc(l[4], 2), ""], ["Services", pc(l[5], 2), ""]],
        figs=[fig("growth", "Real GDP growth", fy, ["GDP growth"], [[r[2] for r in g]], "%", 2, "bar"),
              fig("sector", "Growth by sector since 2000-01", [r[0] for r in rec], ["Agriculture", "Industry", "Services"], [[r[i] for r in rec] for i in (3, 4, 5)], "%", 2, "line"),
              fig("usd", "GDP, US$ billion at current prices", [y for y, _ in usd], ["GDP"], [[v for _, v in usd]], " billion", 1, "line", [y for y, _ in usd]),
              fig("head", "GDP per person, constant 2015 US$", [y for y, _ in pcap], ["GDP per person"], [[v for _, v in pcap]], "", 0, "line", [y for y, _ in pcap])],
        places=None, map=None, tables=[("GDP growth by sector, %", ["Fiscal year", "GDP", "Agriculture", "Industry", "Services"], [[r[0]] + [n(a, 2) for a in r[2:]] for r in reversed(g)])],
        links=[("/finance.html#t=structure", "Charts: what the economy is made of"), ("/datasets/gdp-growth/", "Download: growth by sector"), ("/datasets/gva-by-activity-annual/", "Download: value added by sector"),
               ("/datasets/gva-by-activity-quarterly/", "Download: value added by quarter")],
        source="Growth: Pakistan Bureau of Statistics, national accounts, growth of gross value added at constant basic prices, the headline measure. Industry is published from 2000-01. Fiscal years run July to June, and the latest "
               "years are provisional. Dollar figures: World Bank, World Development Indicators. PBS does not publish GDP by district.")


def industry():
    m = q(f"select month, qim, yoy from {t('lsm_qim')} order by 1")
    lab = [f"{MONTHS[int(a[5:7]) - 1][:3]} {a[:4]}" for a, _, _ in m]
    s = q(f"select fy, industry_growth_pct, manufacturing_growth_pct from {t('gdp_growth')} where industry_growth_pct is not null order by fy_end")
    names = {"A": "Farming, forestry and fishing", "C": "Manufacturing", "G": "Shops and repairs", "I": "Hotels and restaurants", "P": "Education", "Q": "Health and social work", "S": "Other services", "O": "Government"}
    R = q(f"select district_code, psic_section, establishments, workforce from {t('econ_census_2023_psic')}")
    E, F = {}, {}
    for c, sec, e, w in R:
        k = sec if sec in names else "x"
        for key in (c, "PK"):
            E[(key, k)] = E.get((key, k), 0) + (e or 0)
            F[(key, k)] = F.get((key, k), 0) + (w or 0)
    names["x"] = "Everything else"
    tot = {c: sum(F[(c, k)] for k in names if (c, k) in F) for c in {r[0] for r in R} | {"PK"}}
    est = {c: sum(E[(c, k)] for k in names if (c, k) in E) for c in tot}
    order = sorted([k for k in names if k != "x"], key=lambda k: -F[("PK", k)]) + ["x"]
    mix = lambda c: [[div(F.get((c, k), 0), tot[c]) for k in order]]
    codes = sorted(c for c in tot if c in BY)
    manu = {c: F.get((c, "C"), 0) for c in codes}
    ms = {c: div(manu[c], tot[c]) for c in codes}
    rt, rm = ranks({c: tot[c] for c in codes}), ranks(ms)
    P = places_from(codes)
    for c in codes:
        P[SLUG[c]] = {"k": [["People working in establishments", n(tot[c]), rt[c]], ["Establishments", n(est[c]), ""], ["In manufacturing", pc(ms[c]), f"of the workforce, {rm[c]}"], ["Workers per establishment", n(tot[c] / est[c], 1), ""]],
                      "f": {"mix": {"v": [[rnd(a, 1) for a in mix(c)[0]]]}}}
    a = m[-1]
    return dict(
        desc=f"Large factories produced {abs(a[2]):.1f}% {'more' if a[2] >= 0 else 'less'} in {MONTHS[int(a[0][5:7]) - 1]} {a[0][:4]} than a year earlier. Pakistan’s 2023 economic census counted {n(tot['PK'] / 1e6, 1)} million people working in {n(est['PK'] / 1e6, 1)} million establishments.",
        facts=[[f"Large-scale output, {lab[-1]}", pc(a[2]), "on a year earlier"], [f"Industry growth, {s[-1][0]}", pc(s[-1][1], 2), "provisional"], ["People working in establishments", n(tot["PK"] / 1e6, 1) + " million", "2023"], ["In manufacturing", pc(div(F[("PK", "C")], tot["PK"])), "of that workforce"]],
        figs=[fig("mix", "Workforce by activity, 2023", [names[k] for k in order], ["Share of workforce"], mix("PK"), "%", 1, "hbar", compare=True),
              fig("qim", "Large-scale manufacturing output, 2015-16 = 100", lab, ["Output index"], [[b for _, b, _ in m]], "", 1, "line"),
              fig("growth", "Growth in industry and manufacturing", [r[0] for r in s], ["Industry", "Manufacturing"], [[r[1] for r in s], [r[2] for r in s]], "%", 2, "line")],
        places=P, map=dict(cap="Manufacturing, share of the workforce in establishments, 2023", v=ms, breaks=[5, 10, 15, 25], dp=1, unit="%"), tables=[],
        dtable=("Establishments and workforce by district, 2023", ["Establishments", "Workforce", "In manufacturing"], {c: [n(est[c]), n(tot[c]), pc(ms[c])] for c in sorted(codes, key=lambda c: -tot[c])}),
        links=[("/finance.html#t=industry", "Charts: industry by sector"), ("/datasets/econ-census-2023-psic/", "Download: workforce by industry and district"), ("/datasets/lsm-qim/", "Download: monthly output index"), ("/datasets/lsm-sector-indices/", "Download: output by sector")],
        source="Pakistan Bureau of Statistics: Economic Census 2023, the monthly quantum index of large-scale manufacturing, and the national accounts. The economic census covers the four provinces; there is no workbook for Islamabad, Azad Jammu and "
               "Kashmir or Gilgit-Baltistan. It counts people working in premises, so most farm work is left out.")


def trade():
    y = q(f"select fy, sum(exports_usd)/1e9, sum(imports_usd)/1e9 from {t('trade_monthly_totals')} where exports_usd is not null group by 1 having count(*)=12 order by 1")
    fy, ex, im = y[-1]
    part = lambda col: q(f"select country, {col}/1e9 from {t('trade_by_country')} where fy='{fy}' and period='FY_from_quarters' and {col} is not null order by 2 desc limit 10")
    nice = lambda c: {"U.S.America": "United States"}.get(c, c)
    the = lambda c: ("the " if c.startswith("United") else "") + c
    xs, ms = part("exports_usd"), part("imports_usd")
    return dict(
        desc=f"Pakistan exported goods worth ${ex:.1f} billion and imported ${im:.1f} billion in {fy}, a deficit of ${im - ex:.1f} billion. The largest buyer was {the(nice(xs[0][0]))}; the largest supplier was {the(nice(ms[0][0]))}.",
        facts=[[f"Exports, {fy}", f"${ex:.1f} billion", ""], ["Imports", f"${im:.1f} billion", ""], ["Deficit", f"${im - ex:.1f} billion", ""]],
        figs=[fig("time", "Goods trade, US$ billion", [r[0] for r in y], ["Exports", "Imports"], [[r[1] for r in y], [r[2] for r in y]], " billion", 1, "line"),
              fig("to", f"Top ten export markets, US$ billion, {fy}", [nice(c) for c, _ in xs], ["Exports"], [[v for _, v in xs]], " billion", 1, "hbar"),
              fig("from", f"Top ten sources of imports, US$ billion, {fy}", [nice(c) for c, _ in ms], ["Imports"], [[v for _, v in ms]], " billion", 1, "hbar")],
        places=None, map=None, tables=[("Exports and imports of goods, US$ billion", ["Fiscal year", "Exports", "Imports", "Balance"], [[a, n(b, 1), n(c, 1), n(b - c, 1)] for a, b, c in reversed(y)])],
        links=[("/finance.html#t=basket", "Charts: what Pakistan buys and sells"), ("/datasets/trade-by-country/", "Download: trade by partner"), ("/datasets/trade-hs8/", "Download: trade by 8-digit product"), ("/datasets/trade-monthly-totals/", "Download: monthly totals")],
        source="Pakistan Bureau of Statistics, Pakistan Trade Pulse. Goods only, not services. Fiscal years run July to June. PBS revised imports from 2020-21 upwards in August 2026, so older publications show lower figures. Trade is not recorded by district.")


def sbp(key):
    return q(f"select obs_date, value from {t('sbp_observations')} where series_key='{key}' and value is not null order by 1")


NONCOM = "published by the State Bank of Pakistan, whose data may be reused for non-commercial purposes only"


def inflation():
    m, u, r = (dict(sbp("TS_GP_PT_CPI_M." + k)) for k in ("P00011516", "P00041516", "P00051516"))
    a = q(f"select year, value from {t('wdi_comparators')} where country_code='PAK' and indicator='FP.CPI.TOTL.ZG' and value is not null order by 1")
    ds = sorted(m)
    name = lambda d: f"{MONTHS[d.month - 1]} {d.year}"
    lab = [name(d)[:3] + f" {d.year}" for d in ds]
    d, pk = ds[-1], max(ds, key=lambda z: m[z])
    ago = [z for z in ds if (z.year, z.month) == (d.year - 1, d.month)][0]
    grid = {}
    for z in ds:
        grid.setdefault(z.year, {})[z.month] = m[z]
    return dict(
        desc=f"Consumer prices in Pakistan were {n(m[d], 1)}% higher in {name(d)} than a year earlier, against {n(m[ago], 1)}% in {name(ago)}. The peak in this series was {n(m[pk], 1)}%, in {name(pk)}.",
        facts=[[f"Inflation, {lab[-1]}", pc(m[d]), "on a year earlier"], ["Food, urban", pc(u.get(d)), ""], ["Food, rural", pc(r.get(d)), ""]],
        figs=[fig("month", "Consumer price inflation by month", lab, ["Inflation"], [[m[z] for z in ds]], "%", 1, "line"),
              fig("food", "Food inflation by month", lab, ["Urban", "Rural"], [[u.get(z) for z in ds], [r.get(z) for z in ds]], "%", 1, "line"),
              fig("year", "Average inflation each calendar year", [y for y, _ in a], ["Inflation"], [[v for _, v in a]], "%", 1, "bar")],
        places=None, map=None, tables=[("Inflation by month, % on a year earlier", ["Year"] + [z[:3] for z in MONTHS], [[str(y)] + [n(grid[y].get(k), 1) for k in range(1, 13)] for y in sorted(grid, reverse=True)])],
        links=[("/finance.html#t=prices", "Charts: food, fuel, urban and rural prices"), ("/datasets/city-prices-monthly/", "Download: prices of essentials in 17 cities"), ("/datasets/sbp-observations/", "Download: State Bank series")],
        source=f"By month: consumer price index, compiled by the Pakistan Bureau of Statistics and {NONCOM}. By calendar year: World Bank. Price indices are not published by district.")


def rupee():
    m = sbp("TS_GP_ER_FAERPKR_M.E00220")
    a = q(f"select fy, exchange_rate_pkr_per_usd from {t('gdp_indicators')} where exchange_rate_pkr_per_usd is not null order by fy_end")
    e = q(f"select year, value from {t('wdi_comparators')} where country_code='PAK' and indicator='PX.REX.REER' and value is not null order by 1")
    lab = [f"{MONTHS[d.month - 1][:3]} {d.year}" for d, _ in m]
    d, v = m[-1]
    ago = [b for z, b in m if (z.year, z.month) == (d.year - 1, d.month)][0]
    return dict(
        desc=f"One US dollar cost {n(v, 2)} rupees on average in {MONTHS[d.month - 1]} {d.year}, against {n(ago, 2)} a year earlier. It cost {n(a[0][1], 2)} in {a[0][0]}.",
        facts=[[f"Rupees per US dollar, {lab[-1]}", n(v, 2), "monthly average"], ["A year earlier", n(ago, 2), ""], [f"{a[-1][0]} average", n(a[-1][1], 2), ""]],
        figs=[fig("month", "Rupees per US dollar, monthly average", lab, ["Rupees per dollar"], [[b for _, b in m]], "", 2, "line"),
              fig("year", "Rupees per US dollar, fiscal-year average", [y for y, _ in a], ["Rupees per dollar"], [[b for _, b in a]], "", 2, "bar"),
              fig("reer", "Real value of the rupee against trading partners, 2010 = 100", [y for y, _ in e], ["Real effective rate"], [[b for _, b in e]], "", 1, "line", [y for y, _ in e],
                  note="Above 100 means Pakistan’s goods cost more relative to its partners’ than in 2010.")],
        places=None, map=None, tables=[("Rupees per US dollar by fiscal year", ["Fiscal year", "Average"], [[y, n(b, 2)] for y, b in reversed(a)])],
        links=[("/finance.html#t=rupee", "Charts: the rupee and the external balance"), ("/datasets/sbp-observations/", "Download: State Bank series"), ("/datasets/gdp-indicators/", "Download: yearly averages")],
        source=f"By month: {NONCOM[0].upper() + NONCOM[1:]}. By fiscal year: Pakistan Bureau of Statistics, national accounts. Real effective rate: World Bank. The exchange rate is national, so there is no district view.")


# ── state ───────────────────────────────────────────────────────────────────

def tax():
    R = q(f"select fy, case when tax_type='direct' then 'Direct taxes' when head='sale' then 'Sales tax' when head='custom' then 'Customs' else 'Excise' end, sum(collection_pkr_mn)/1e3 from {t('fbr_tax_collection')} group by 1,2")
    fys, heads = sorted({r[0] for r in R}), ["Direct taxes", "Sales tax", "Customs", "Excise"]
    v = {(a, b): c for a, b, c in R}
    tot = {f: sum(v.get((f, h), 0) for h in heads) for f in fys}
    f = {}
    for y, i, x in q(f"select year, indicator, value from {t('imf_pakistan_fiscal')} where dataset='FPP' and indicator in ('rev','exp','d') and value is not null"):
        f.setdefault(i, {})[y] = x
    ys = sorted(set(f["rev"]) | set(f["exp"]))
    l, p = fys[-1], fys[-2]
    return dict(
        desc=f"The Federal Board of Revenue collected Rs {n(tot[l] / 1000, 1)} trillion in {l}, up from Rs {n(tot[p] / 1000, 1)} trillion in {p}. Direct taxes were {div(v[(l, 'Direct taxes')], tot[l]):.0f}% of it.",
        facts=[[f"Tax collected, {l}", f"Rs {n(tot[l] / 1000, 1)} trillion", "before inflation"], ["Direct taxes", pc(div(v[(l, "Direct taxes")], tot[l])), "of the total"],
               [f"Government revenue, {ys[-1]}", pc(f["rev"][ys[-1]]), "of GDP"], [f"Government spending, {ys[-1]}", pc(f["exp"][ys[-1]]), "of GDP"]],
        figs=[fig("gdp", "Government revenue and spending, share of GDP", ys, ["Revenue", "Spending"], [[f["rev"].get(y) for y in ys], [f["exp"].get(y) for y in ys]], "%", 1, "line", ys),
              fig("debt", "Public debt, share of GDP", sorted(f["d"]), ["Debt"], [[f["d"][y] for y in sorted(f["d"])]], "%", 1, "line", sorted(f["d"]),
                  note="The jump in 1972, the year after East Pakistan separated, is in the IMF’s own series."),
              fig("mix", "Federal tax by kind, share of the total", fys, heads, [[div(v.get((y, h)), tot[y]) for y in fys] for h in heads], "%", 1, "line")],
        places=None, map=None, tables=[("Federal tax collected, Rs billion", ["Fiscal year"] + heads + ["Total"], [[y] + [n(v.get((y, h))) for h in heads] + [n(tot[y])] for y in reversed(fys)])],
        links=[("/state.html?t=tax", "Charts: tax and the federal budget"), ("/datasets/fbr-tax-collection/", "Download: tax collected by head"), ("/datasets/budget-lines/", "Download: federal budget lines"), ("/datasets/imf-pakistan-fiscal/", "Download: public finances since 1950")],
        source="Federal Board of Revenue; International Monetary Fund, Public Finances in Modern History. Rupee totals are not adjusted for inflation. Federal tax is not published by district.")


def court_codes():
    """LJCP's district names on the 2023 frame, with the aliases the profiles use."""
    sys.path.insert(0, str(ROOT / "etl/places"))
    from build_profiles import COURT_ALIASES
    by = {re.sub(r"\s+district$", "", d["census_name"].lower()): d["code"] for d in DS}
    def code(name):
        k = re.sub(r"\s+agency$", "", name.lower().strip())
        return by.get(COURT_ALIASES.get(k, k))
    return code


def courts():
    N = q(f"select year, sum(pending_end), sum(instituted), sum(disposed), count(distinct province) from {t('ljcp_case_flows')} where category='all' and court_tier='all_courts' group by 1 order by 1")
    extra = {y: (a, b, c) for y, a, b, c in q(f"select year, sum(pending_end), sum(instituted), sum(disposed) from {t('ljcp_case_flows')} where category='all' and province='Balochistan' and court_tier is null group by 1")}
    nat = {y: (a, b, c) if k == 5 else tuple(i + (j or 0) for i, j in zip((a, b, c), extra[y])) for y, a, b, c, k in N}
    ys = sorted(nat)
    code = court_codes()
    D = {}
    for y, d, p, i, s, r in q(f"select year, district, pending_end, instituted, disposed, pending_per_100k from {t('ljcp_court_districts')}"):
        if code(d):
            D.setdefault(code(d), {})[y] = (p, i, s, r)
    per = {c: v[2024][3] for c, v in D.items() if 2024 in v}
    rk = ranks(per)
    P = places_from(D)
    for c, v in D.items():
        last = max(v)
        p, i, s, r = v[last]
        P[SLUG[c]] = {"k": [[f"Cases pending, end of {last}", n(p), ""], ["Per 100,000 people", n(r), rk.get(c, "") if last == 2024 else ""] if last == 2024 or 2024 not in v else ["Per 100,000 people, 2024", n(per[c]), rk[c]],
                            [f"Decided per 100 filed, {last}", n(div(s, i)), ""]],
                      "f": {"flow": {"v": [[v.get(y, (None,) * 4)[1] for y in ys], [v.get(y, (None,) * 4)[2] for y in ys]]}, "pend": {"v": [[v.get(y, (None,) * 4)[0] for y in ys]]}}}
    l = ys[-1]
    return dict(
        desc=f"{n(nat[l][0] / 1e6, 2)} million cases were waiting in Pakistan’s district courts at the end of {l}. {n(nat[l][1] / 1e6, 1)} million were filed that year and {n(nat[l][2] / 1e6, 1)} million decided.",
        facts=[[f"Cases pending, end of {l}", n(nat[l][0]), ""], ["Filed in the year", n(nat[l][1]), ""], ["Decided in the year", n(nat[l][2]), ""]],
        figs=[fig("pend", "Cases pending at year end", ys, ["Pending"], [[nat[y][0] for y in ys]], "", 0, "bar"), fig("flow", "Cases filed and decided", ys, ["Filed", "Decided"], [[nat[y][1] for y in ys], [nat[y][2] for y in ys]], "", 0, "bar")],
        places=P, map=dict(cap="Cases pending per 100,000 people, end of 2024", v=per, breaks=[200, 400, 700, 1000], dp=0, unit=" pending per 100,000"), tables=[],
        dtable=("District courts, 2024", ["Pending", "Per 100,000 people", "Decided per 100 filed"], {c: [n(D[c][2024][0]), n(per[c]), n(div(D[c][2024][2], D[c][2024][1]))] for c in sorted(per, key=lambda c: -(per[c] or 0))}),
        links=[("/state.html?t=courts", "Charts: courts, cases and judges"), ("/datasets/ljcp-court-districts/", "Download: cases by district"), ("/datasets/ljcp-case-flows/", "Download: cases by province"), ("/datasets/ljcp-judges-province/", "Download: judges")],
        source="Law and Justice Commission of Pakistan, annual judicial statistics. District courts only. The 2025 edition has no district tables for Punjab or Balochistan. Rates use the 2023 census population. "
               "Few cases in a district can mean that people do not go to court there, not that cases are settled quickly.")


def crime():
    R = q(f"select year, offence, value from {t('police_crime_annual')} where region='Pakistan' and geography_level<>'district' and source_family='pbs_national_police_bureau'")
    v = {(y, o): x for y, o, x in R}
    assert len(v) == len(R), "offences repeat within a year"
    ys = sorted({y for y, _ in v})
    l = ys[-1]
    prov = {r: {} for r in ("Punjab", "Sindh", "KP", "Balochistan", "ICT")}
    for r, y, x in q(f"select region, year, value from {t('police_crime_annual')} where geography_level='region' and source_family='pbs_national_police_bureau' and offence='Murder'"):
        if r in prov:
            prov[r][y] = x
    pop = {"KP": "Khyber Pakhtunkhwa", "ICT": "Islamabad"}
    code = court_codes()
    alias = {"chitral lower": "lower chitral", "chitral upper": "upper chitral", "dir lower": "lower dir", "dir upper": "upper dir", "kohistan lower": "lower kohistan", "kohistan upper": "upper kohistan",
             "kohistan kolai palas": "kolai palas kohistan", "battagram": "batagram", "jhelum valley": "jhelum valley"}
    offs = ["Murder", "Abduction", "Motorcycle Theft", "Car Theft"]
    D, AJ = {}, {}
    for g, y, o, x in q(f"select geography, year, offence, value from {t('police_crime_district')} where region='KP'"):
        c = code(alias.get(g.lower(), g))
        if c:
            D.setdefault(c, {})[(y, o)] = x
    census = census23("1", "POPULATION-2023 / ALL SEXES")
    mur = {c: 1e5 * d[(l, "Murder")] / census[c] for c, d in D.items() if d.get((l, "Murder")) is not None and c in census}
    rk = ranks(mur)
    P = {}
    for c, d in D.items():
        if c not in mur:
            continue
        P[SLUG[c]] = {"k": [[f"Murders reported, {l}", n(d[(l, "Murder")]), ""], ["Per 100,000 people", n(mur[c], 1), rk[c].replace(" of ", " of the ") + " in Khyber Pakhtunkhwa"]],
                      "f": {"kp": {"v": [[d.get((y, o)) for y in ys] for o in offs]}}}
    tot = lambda o: [sum(d.get((y, o)) or 0 for d in D.values()) for y in ys]
    names = ["Murder", "Attempt to Murder", "Kidnapping /Abduction", "Robbery", "Burglary", "M.V. Theft/ Snatching"]
    nice = {"Attempt to Murder": "Attempted murder", "Kidnapping /Abduction": "Kidnapping and abduction", "M.V. Theft/ Snatching": "Vehicle theft and snatching"}
    return dict(
        desc=f"Police in Pakistan recorded {n(v[(l, 'Total')] / 1e6, 2)} million offences in {l}, including {n(v[(l, 'Murder')])} murders and {n(v[(l, 'Robbery')])} robberies. These are cases reported to the police, not all crime.",
        facts=[[f"Offences recorded, {l}", n(v[(l, "Total")]), ""], ["Murders", n(v[(l, "Murder")]), ""], ["Robberies", n(v[(l, "Robbery")]), ""]],
        figs=[fig("kind", f"Offences recorded by kind, {l}", [nice.get(o, o) for o in names], ["Recorded"], [[v.get((l, o)) for o in names]], "", 0, "hbar"),
              fig("murder", "Murders and attempted murders recorded", ys, ["Murder", "Attempted murder"], [[v.get((y, "Murder")) for y in ys], [v.get((y, "Attempt to Murder")) for y in ys]], "", 0, "line"),
              fig("prov", f"Murders recorded by province, {l}", [pop.get(r, r) for r in prov], ["Murders"], [[prov[r].get(l) for r in prov]], "", 0, "hbar"),
              fig("kp", "Selected offences recorded", ys, ["Murder", "Abduction", "Motorcycle theft", "Car theft"], [tot(o) for o in offs], "", 0, "line", who="Khyber Pakhtunkhwa")],
        places=P, map=None, tables=[("Offences recorded, Pakistan", ["Offence"] + [str(y) for y in ys], [[nice.get(o, o)] + [n(v.get((y, o))) for y in ys] for o in names + ["Total"]])],
        dtable=(f"Murders recorded by district, Khyber Pakhtunkhwa, {l}", ["Murders", "Per 100,000 people"], {c: [n(D[c][(l, "Murder")]), n(mur[c], 1)] for c in sorted(mur, key=lambda c: -mur[c])}),
        picknote="Only Khyber Pakhtunkhwa’s police publish these offences by district, so only its districts are listed.",
        links=[("/state.html?t=crime", "Charts: crime and policing"), ("/datasets/police-crime-annual/", "Download: offences by province"), ("/datasets/police-crime-district/", "Download: offences by district"), ("/datasets/sindh-crime-annual/", "Download: Sindh by offence")],
        source="National Police Bureau, published by the Pakistan Bureau of Statistics; Khyber Pakhtunkhwa Police yearbooks for districts. Counts depend on what people report and what the police register, so a higher figure can mean better recording. Rates use the 2023 census.")


def power():
    L = q(f"select disco, fy, hours_reported from {t('loadshedding_disco_fy')} where disco not in ('BTPL','TESCO')")
    v = {(d.replace("K-Electric", "KE"), f): h for d, f, h in L}
    fys = sorted({f for _, f in v})
    ds = sorted({d for d, _ in v})
    l = fys[-1]
    full = {"KE": "K-Electric"}
    med = lambda f: (lambda s: s[len(s) // 2] if len(s) % 2 else (s[len(s) // 2 - 1] + s[len(s) // 2]) / 2)(sorted(v[(d, f)] for d in ds if (d, f) in v))
    G = q(f"select fiscal_year, case when technology ilike 'HYDEL%' then 'Hydro' when technology='NUCLEAR' then 'Nuclear' when technology in ('WIND','SOLAR') or technology ilike 'BIOGAS%' then 'Wind, solar and bagasse' "
          f"when technology ilike '%COAL%' then 'Coal' else 'Gas and oil' end, sum(generation_gwh)/1e3 from {t('nepra_plant_years')} group by 1,2")
    gy, gk = sorted({r[0] for r in G}), ["Hydro", "Gas and oil", "Coal", "Nuclear", "Wind, solar and bagasse"]
    g = {(a, b): c for a, b, c in G}
    gt = {y: sum(g.get((y, k)) or 0 for k in gk) for y in gy}
    X = {c: (d, s) for c, d, s in q(f"select district_code, disco, split_with from {t('district_disco_crosswalk')}")}
    P = {}
    for c, (d, s) in X.items():
        if c not in BY or d not in ds:
            continue
        nm = full.get(d, d)
        P[SLUG[c]] = {"k": [["Supplied mainly by", nm, f"part served by {s}" if s else ""], [f"Hours without power a day, {l}", n(v.get((d, l)), 1), f"{nm}’s own report, across its whole area"]],
                      "f": {"shed": {"v": [[v.get((d, f)) for f in fys]], "s": [nm], "note": f"This is {nm}’s figure for its whole area, not for {NAME[c]}."}}}
    gl = gy[-1]
    worst = max((d for d in ds if (d, l) in v), key=lambda d: v[(d, l)])
    GS = {(a, b): c for a, b, c in q(f"select fiscal_year, province, supply_mmcfd from {t('gas_supply_province')}")}
    sy, sp = sorted({a for a, _ in GS}), ["Sindh", "Khyber Pakhtunkhwa", "Balochistan", "Punjab"]
    assert set(b for _, b in GS) >= set(sp), {b for _, b in GS}
    return dict(
        desc=f"Pakistan’s distribution companies reported between {n(min(v[(d, l)] for d in ds if (d, l) in v), 1)} and {n(v[(worst, l)], 1)} hours of load shedding a day in {l}; {full.get(worst, worst)} reported the most. "
             f"Hydropower made {div(g[(gl, 'Hydro')], gt[gl]):.0f}% of the electricity generated in {gl}.",
        facts=[[f"Most hours without power a day, {l}", n(v[(worst, l)], 1), full.get(worst, worst)], [f"Electricity generated, {gl}", n(gt[gl]) + " TWh", "plants reporting to NEPRA"], ["From hydro", pc(div(g[(gl, "Hydro")], gt[gl])), ""]],
        figs=[fig("shed", "Hours of load shedding a day, as the companies report it", fys, ["Median company"], [[med(f) for f in fys]], " hours", 1, "line", compare=True, who="The middle company of ten"),
              fig("disco", f"Hours of load shedding a day by company, {l}", [full.get(d, d) for d in sorted((d for d in ds if (d, l) in v), key=lambda d: -v[(d, l)])], ["Hours"], [sorted((v[(d, l)] for d in ds if (d, l) in v), reverse=True)], " hours", 1, "hbar"),
              fig("gen", "Electricity by source, share of generation", gy, gk, [[div(g.get((y, k)), gt[y]) for y in gy] for k in gk], "%", 1, "line"),
              fig("gas", "Natural gas produced by province, million cubic feet a day", sy, sp, [[GS.get((y, p)) for y in sy] for p in sp], "", 0, "line")],
        places=P, map=None, tables=[("Hours of load shedding a day by company", ["Company"] + fys[-6:], [[full.get(d, d)] + [n(v.get((d, f)), 1) for f in fys[-6:]] for d in ds])],
        picknote="Power cuts are reported by company, not by district. Choosing a district shows the company that supplies most of it.",
        links=[("/state.html?t=discos", "Charts: power and gas"), ("/datasets/loadshedding-disco-fy/", "Download: load shedding by company"), ("/datasets/nepra-plant-years/", "Download: power plants by year"), ("/datasets/gas-consumption-sector/", "Download: gas by sector")],
        source="National Electric Power Regulatory Authority (NEPRA). Load-shedding hours are the companies’ own claims, and NEPRA has said they understate the real hours. Generation covers the plants in NEPRA’s annual reports. Gas: Oil and Gas Regulatory Authority.")


def floods():
    R = q(f"select district_code, period_start, flooded_km2, district_area_km2, population_exposed, low_coverage from {t('flood2022_weekly')}")
    wk = sorted({r[1] for r in R})
    lab = [f"{d.day} {MONTHS[d.month - 1][:3]} {d.year}" for d in wk]
    nat = [sum(r[2] or 0 for r in R if r[1] == w) for w in wk]
    area = sum(r[3] or 0 for r in R if r[1] == wk[0])
    M = {r[0]: r for r in q(f"select district_code, peak_share_of_district_area, peak_flooded_km2, peak_population_exposed, peak_week, weeks_at_or_above_5pct, n_weeks from {t('flood2022_district')}") if r[0] in BY}
    mx = max((m[1] or 0) for m in M.values())
    k = 100 if mx <= 1.5 else 1
    share = {c: (m[1] or 0) * k for c, m in M.items()}
    rk = ranks(share)
    W_ = {}
    for c, w, f, a, p, low in R:
        W_.setdefault(c, {})[w] = div(f, a)
    P = {}
    for c, m in M.items():
        P[SLUG[c]] = {"k": [["Most of the district under water in any week", pc(share[c]), rk[c]], ["People in flooded areas at the peak", n(m[3]), ""], ["Weeks with 5% or more under water", n(m[5]), f"of {m[6]} observed"]],
                      "f": {"week": {"v": [[rnd(W_[c].get(w), 1) for w in wk]]}}}
    exp = max(sum(r[4] or 0 for r in R if r[1] == w) for w in wk)
    top = max(share, key=share.get)
    dea = q(f"""select period_start, period_end, max(value) from {t('climate_impacts')} where metric='deaths_total' and admin_level='country' group by 1,2 order by 2""")
    season = {}
    for a, b, x in dea:
        season[str(b)[:4]] = max(season.get(str(b)[:4], 0), x)
    facts = [["Land under water, late August 2022", n(nat[0]) + " sq km", pc(div(nat[0], area)) + " of the area mapped"], ["People in flooded areas", n(exp / 1e6, 1) + " million", "at the peak"]]
    if season:
        y = max(season)
        facts.append([f"Monsoon deaths reported, {y}", n(season[y]), "National Disaster Management Authority"])
    return dict(
        desc=f"Satellites saw {n(nat[0])} square kilometres of Pakistan under water in the last week of August 2022, where {n(exp / 1e6, 1)} million people lived. {NAME[top]} was the worst hit, with {share[top]:.0f}% of the district flooded.",
        facts=facts,
        figs=[fig("week", "Share of land under water, 2022 floods", lab, ["Under water"], [[div(x, area) for x in nat]], "%", 1, "line", [(w - wk[0]).days for w in wk], True, note="Each point is a week the satellite covered. Weeks between them were not observed.")],
        places=P, map=dict(cap="Most of the district under water in any observed week, 2022", v=share, breaks=[2, 10, 25, 50], dp=1, unit="%"), tables=[],
        dtable=("The 2022 floods by district", ["Peak share under water", "People in flooded areas", "Weeks at 5% or more"], {c: [pc(share[c]), n(M[c][3]), n(M[c][5])] for c in sorted(share, key=lambda c: -share[c])}),
        links=[("/state.html?t=floods", "Charts: floods and reservoirs"), ("/datasets/flood2022-weekly/", "Download: flooded area by week"), ("/datasets/flood2022-district/", "Download: peak by district"), ("/datasets/climate-impacts/", "Download: monsoon losses")],
        source="UNOSAT, from NOAA-20 satellite images, 25 August 2022 to 15 January 2023. These are preliminary analyses, not checked on the ground, and cloud can hide water. They include land that is normally wet. Only the 2022 floods have been mapped by district here.")


def head(slug, t):
    """The one figure a report is listed by, and what it is: (figure, label)."""
    f = {a: (b, c) for a, b, c in t["facts"]}
    k = [a for a in f]
    last = lambda i, j=0: next(x for x in t["figs"] if x["id"] == i)["v"][j][-1]
    if slug == "population":
        return n(last("time") / 1e6, 1) + "m", "people, 2023 census"
    if slug == "courts":
        return n(last("pend") / 1e6, 2) + "m", "cases pending, end of " + k[0][-4:]
    if slug == "crime":
        return n(float(f[k[0]][0].replace(",", "")) / 1e6, 2) + "m", "offences recorded, " + k[0][-4:]
    if slug == "floods":
        return f[k[1]][0].replace(" million", "m"), "people in flooded areas, 2022"
    if slug == "crops":
        return f[k[0]][0] + "m t", "wheat, " + k[0].split(", ")[1]
    if slug == "tax":
        return f[k[0]][0].replace(" trillion", "tn"), "federal tax, " + k[0].split(", ")[1]
    if slug == "trade":
        return f[k[0]][0].replace(" billion", "bn"), "exports, " + k[0].split(", ")[1]
    label = {"education": "can read, ages 10 and over, 2023", "health": "deaths before age five per 1,000 births", "work": "in work, ages 10 and over, 2023", "poverty": "poor in several ways, 2019-20",
             "gdp": "growth, " + k[0][-7:], "industry": "factory output, year to " + k[0][-8:], "inflation": "year to " + k[0][-8:],
             "rupee": "to the US dollar, " + k[0][-8:], "power": "hours cut a day at worst, " + k[0][-7:]}[slug]
    v = f[k[0]][0]
    return ("+" + v if slug == "industry" and v[0] not in "−–" else v), label
