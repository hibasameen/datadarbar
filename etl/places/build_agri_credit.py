"""Agricultural credit by district, from the State Bank of Pakistan, 2007 to 2024.

SBP's Agricultural Credit Department publishes, every half year, what banks
lent to agriculture in each district: disbursements, recoveries and the amount
outstanding, for the farm sector by size of holding and for the non-farm sector
(livestock, poultry, fisheries and the like). etl/sbp_agri_credit/ reads the 31
releases into one long table; this turns that into the two catalogue tables and
the Places group. Five things about the source decide how it is used here.

**The figures are cumulative within the fiscal year.** A July-December release
and a July-June release overlap; they are never added. Places draws full fiscal
years only. Jul-Dec 2022, 2022-23 and Jul-Dec 2023 were never published at
district level, so 2022-23 is missing from the series.

**SBP's printed totals are not used.** The Total columns carry stale values in
places (Umerkot's non-farm borrowers read 13,920 in three different periods),
so every total here is the sum of the holding classes, which do reconcile:
districts to the provincial bank total in 2,297 of 2,304 blocks.

**Microfinance is outside the districts.** From 2016-17 SBP prints one MFI row
per province that it does not allocate; before that microfinance is not shown
at all. The district figures are bank lending only.

**SBP does not say how a loan is assigned to a district.** The circular that
set up the return (ACD Circular No. 2 of 2007, amended by No. 3) and the return
forms themselves (3-ACD, 4-ACD) give no rule: each bank fills in one statement
by district. The figures show it is not where the land is. Islamabad has Rs 3.0
bn to eleven borrowers in Jul-Dec 2007 and Rs 34 bn of "farm" credit to 250
borrowers in 2023-24; Karachi and Lahore carry most large non-farm lending. So
large loans sit with the lending office or the borrower's registered address.
Which of the two is not documented. The Places group leads with credit to
subsistence holdings, which this affects least, and says so on the rest.

**The frame is SBP's own and older than 2023.** Tribal agencies and Frontier
Regions are listed separately (the Frontier Regions are added to the district
they joined in 2018), Karachi is one unit, and districts divided since appear
whole. A unit that is now several districts is drawn across all of them as one
figure, and says so. A district SBP started listing part-way through (Chiniot,
Sujawal, Sohbatpur, ...) is drawn with its parent for the years before.

Borrower counts change meaning: "borrowers" until 2015-16 with no definition
printed, "disbursed borrowers" and "outstanding borrowers" separately from
2016-17. Only the later series is a Places indicator. Outstanding amounts are
principal (the 2007-08 releases do not say, and are left out of that series).
Amounts are nominal rupees.

Usage:
  build_agri_credit.py --src <raw_data/sbp_agri_credit_district/derived> --geo <districts_2023_geo.js>
                       --out-district <parquet> --out-long <parquet> --out-places <parquet>
"""
import argparse, json, pathlib, re

GROUP = 'agriCredit'
SUBTOPIC = 'Agricultural credit'
# Money adds up across districts but is not a count of people, so it has its own
# metric form. Typed 'Source value', Places offered rupees as a % of population.
RUPEES = 'Amount (Rs million)'
IND = {
    'farm_subsistence_mn': ('Farm credit to subsistence holdings in the year (Rs million)', 1,
                            RUPEES),
    'farm_disbursed_mn': ('Farm credit disbursed in the year (Rs million)', 1,
                          RUPEES),
    'farm_subsistence_pct': ('Farm credit going to subsistence holdings (%)', 1,
                             'Published percentage / proportion'),
    'farm_outstanding_mn': ('Farm credit outstanding at end of June, principal (Rs million)', 1,
                            RUPEES),
    'farm_borrowers': ('Farm borrowers receiving credit in the year', 0, 'Source count'),
    'nonfarm_disbursed_mn': ('Non-farm agricultural credit disbursed in the year (Rs million)', 1,
                             RUPEES),
}
SUM_OK = {RUPEES: True}   # absent from POP_OK, so never read per head
HREVIEW = ('State Bank of Pakistan district returns, full fiscal years (July-June), nominal rupees. Bank lending '
           'only: microfinance is reported by province and is not in the district figures. SBP does not say how '
           'banks assign a loan to a district; large loans appear under the cities where lenders and corporate '
           'borrowers have their offices, not where the land is. Totals are summed from '
           'the holding classes, not taken from SBP\u2019s printed total columns. 2022-23 was not published')

# SBP's spelling -> the 2023 district(s). One name: renamed or respelt. Several: a unit since divided.
ALIAS = {
    # Azad Jammu & Kashmir
    'hattian': ['JHELUM VALLEY'], 'neelum (ath muqam)': ['NEELUM'], 'poonch (rawla kot)': ['POONCH'],
    # Balochistan
    'bolan': ['KACHHI'], 'gawadar': ['GWADAR'], 'kech (turbat)': ['KECH'], 'khalat': ['KALAT'],
    'musa khael': ['MUSAKHEL'], 'qilla saifullah': ['KILLA SAIFULLAH'], 'sibbi': ['SIBI'],
    'lehri': ['SIBI'],                      # a district 2013-2018, since returned to Sibi
    'kalat': ['KALAT', 'SURAB'], 'loralai': ['LORALAI', 'DUKI'], 'qilla abdullah': ['KILLA ABDULLAH', 'CHAMAN'],
    # Gilgit-Baltistan
    'diamir': ['DIAMER'], 'gizer': ['GHIZER'], 'hunza nagar': ['HUNZA', 'NAGAR'], 'skardu': ['SKARDU', 'SHIGAR'],
    # Khyber Pakhtunkhwa
    'abbotabad': ['ABBOTTABAD'], 'bajur agency': ['BAJAUR'], 'battagram': ['BATAGRAM'], 'bunair': ['BUNER'],
    'dir lower': ['LOWER DIR'], 'dir upper': ['UPPER DIR'], 'kala dhaka': ['TORGHAR'],
    'khyber agency': ['KHYBER'], 'kurram agency': ['KURRAM'], 'malakand': ['MALAKAND PROTECTED AREA'],
    'mohmand agency': ['MOHMAND'], 'north waziristan agency': ['NORTH WAZIRISTAN'], 'nowshehra': ['NOWSHERA'],
    'orakzai agency': ['ORAKZAI'], 'south waziristan agency': ['SOUTH WAZIRISTAN'],
    'sauth waziristan agency': ['SOUTH WAZIRISTAN'],
    'f.r. bannu': ['BANNU'], 'f.r. d.i.khan': ['DERA ISMAIL KHAN'], 'f.r. kohat': ['KOHAT'],
    'f.r. lakki marwat': ['LAKKI MARWAT'], 'f.r. peshawar': ['PESHAWAR'], 'f.r. tank': ['TANK'],
    'chitral': ['LOWER CHITRAL', 'UPPER CHITRAL'],
    'kohistan': ['KOLAI PALAS KOHISTAN', 'UPPER KOHISTAN', 'LOWER KOHISTAN'],
    # Punjab (SBP lists Islamabad here)
    'd.g.khan': ['DERA GHAZI KHAN'], 'gujarat': ['GUJRAT'], 'jehlum': ['JHELUM'],
    'mandibahauddin': ['MANDI BAHAUDDIN'], 'rahimyar khan': ['RAHIM YAR KHAN'], 'shekhupura': ['SHEIKHUPURA'],
    # Sindh
    'jaccobabad': ['JACOBABAD'], 'kamber & shadad kot': ['KAMBAR SHAHDAD KOT'],
    'kamber/shadad kot': ['KAMBAR SHAHDAD KOT'], 'kashmore - kandhkot': ['KASHMORE'],
    'kashmore/kandhkot': ['KASHMORE'], 'mirpurkhas': ['MIRPUR KHAS'], 'naushero feroz': ['NAUSHAHRO FEROZE'],
    'nawabshah': ['SHAHEED BENAZIRABAD'], 'umerkot': ['UMER KOT'],
    'khan': ['TANDO MUHAMMAD KHAN'],        # the name wraps onto a second line in three early releases
    'karachi': ['KARACHI CENTRAL', 'KARACHI EAST', 'KARACHI SOUTH', 'KARACHI WEST', 'MALIR', 'KORANGI', 'KEAMARI'],
}
# Districts SBP began to list part-way through the series, and the unit that held them before.
PARENT_BEFORE = {'CHINIOT': 'JHANG', 'SUJAWAL': 'THATTA', 'SOHBATPUR': 'JAFFARABAD', 'KHARMANG': 'SKARDU',
                 'HUNZA': 'GILGIT', 'NAGAR': 'GILGIT', 'HAVELI': 'BAGH', 'JHELUM VALLEY': 'MUZAFFARABAD',
                 'TORGHAR': 'MANSEHRA'}
BOOKED_SHARE = 0.7   # share of credit in the largest class above which a note warns about the district
_norm = lambda s: re.sub(r'[^a-z]', '', s.lower().replace('district', ''))


def vocab():
    """Same shape as a curated_groups.json entry; read by extra_groups.py."""
    return [{
        'group_key': GROUP, 'topic': 'agriculture', 'topic_label': 'Agriculture',
        'group_label': 'Agricultural credit — State Bank of Pakistan',
        'dataset': 'State Bank of Pakistan, district-wise agriculture credit returns, 2007-08 to 2023-24',
        'dp': {k: v[1] for k, v in IND.items()},
        'indicators': {k: v[0] for k, v in IND.items()},
    }]


def mapping(countable):
    """Entries for build_hierarchy, in the crosswalk's own shape."""
    out = []
    for k, (label, dp, form) in IND.items():
        o = dict(level='district', group_key=GROUP, indicator=k, label=label,
                 measure=label, metric='', dp=dp, source='place')
        out.append(dict(
            proposed_topic='Agriculture', proposed_subtopic=SUBTOPIC,
            indicator_family='Agricultural credit (State Bank of Pakistan)',
            metric_form=form, suggested_controls='District; fiscal year', definition_review=HREVIEW,
            legacy_modes=(['Source value', 'Share of total', 'Per 1,000 people']
                          if countable(o) else ['Source value']),
            original=o))
    return out


def main():
    import duckdb
    ap = argparse.ArgumentParser()
    ap.add_argument('--src', required=True)
    ap.add_argument('--geo', required=True)
    ap.add_argument('--out-district', required=True)
    ap.add_argument('--out-long', required=True)
    ap.add_argument('--out-places', required=True)
    a = ap.parse_args()

    js = pathlib.Path(a.geo).read_text()
    gj = json.loads(js[js.index('=') + 1:].rstrip().rstrip(';'))
    code = {_norm(f['properties']['n']): f['properties']['code'] for f in gj['features']}
    gname = {f['properties']['code']: f['properties']['n'].replace(' DISTRICT', '').title() for f in gj['features']}

    con = duckdb.connect()
    con.execute('SET threads TO 1')
    src = (pathlib.Path(a.src) / 'agri_credit_district_long.csv.gz').as_posix()
    con.execute(f"""CREATE TABLE lng AS SELECT * FROM read_csv('{src}', header=true, sample_size=-1,
                    types={{'period_end':'DATE','value':'DOUBLE','source_row':'INTEGER','months':'INTEGER'}})""")

    # ── every cell as published ─────────────────────────────────────────────
    con.execute("""CREATE TABLE agri_credit_long AS
        SELECT period_end, printf('%d-%s', 1999 + substr(fiscal_year, 3, 2)::INT, substr(fiscal_year, 3, 2)) AS fiscal_year,
               months, province, row_kind, name, sector, holding_class, measure, value,
               layout, source_format, source_file, source_row
        FROM lng ORDER BY period_end, sector, province, abs(source_row), holding_class, measure""")

    # ── SBP's names onto the 2023 districts ─────────────────────────────────
    names = con.sql("SELECT DISTINCT province, name FROM lng WHERE row_kind = 'district' ORDER BY 1, 2").fetchall()
    xw, unmatched = [], []
    for prov, nm in names:
        targets = ALIAS.get(nm.lower(), [nm])
        codes = [code.get(_norm(t)) for t in targets]
        if None in codes:
            unmatched.append((prov, nm)); continue
        xw.append((prov, nm, ' '.join(codes), ', '.join(gname[c] for c in codes)))
    if unmatched:
        raise SystemExit(f'SBP districts not in the geography layer: {unmatched}')
    con.execute('CREATE TABLE xw(province TEXT, name TEXT, codes TEXT, district TEXT)')
    con.executemany('INSERT INTO xw VALUES (?,?,?,?)', xw)

    # ── one row per release and SBP district; totals summed from the classes ─
    amt = lambda sec, cl, me: (f"sum(value) FILTER (WHERE sector = '{sec}' AND measure IN ({me})"
                               + (f" AND holding_class = '{cl}')" if cl else " AND holding_class <> 'total')"))
    DISB, OUTS = "'disb_amount'", "'outst_principal', 'outstanding'"
    BORR = "'disb_borrowers', 'borrowers'"
    con.execute(f"""CREATE TABLE agri_credit_district AS
        SELECT l.period_end,
               printf('%d-%s', 1999 + substr(any_value(l.fiscal_year), 3, 2)::INT, substr(any_value(l.fiscal_year), 3, 2)) AS fiscal_year,
               any_value(l.months) AS months, l.province, l.name AS sbp_district,
               x.codes AS district_code, x.district,
               {amt('farm', None, DISB)} AS farm_disbursed_mn,
               {amt('farm', 'subsistence', DISB)} AS farm_subsistence_mn,
               {amt('farm', 'economic', DISB)} AS farm_economic_mn,
               {amt('farm', 'above_economic', DISB)} AS farm_above_economic_mn,
               {amt('non_farm', None, DISB)} AS nonfarm_disbursed_mn,
               {amt('non_farm', 'small_farm', DISB)} AS nonfarm_small_mn,
               {amt('non_farm', 'large_farm', DISB)} AS nonfarm_large_mn,
               {amt('farm', None, OUTS)} AS farm_outstanding_mn,
               {amt('non_farm', None, OUTS)} AS nonfarm_outstanding_mn,
               CASE any_value(l.layout) WHEN 'L4' THEN 'not stated' ELSE 'principal' END AS outstanding_basis,
               {amt('farm', None, BORR)} AS farm_borrowers,
               {amt('non_farm', None, BORR)} AS nonfarm_borrowers,
               CASE WHEN any_value(l.layout) = 'L5' OR l.period_end = DATE '2016-12-31'
                    THEN 'borrowers receiving credit in the period' ELSE 'not stated' END AS borrowers_basis,
               any_value(l.source_file) AS source_file
        FROM lng l JOIN xw x ON x.province = l.province AND x.name = l.name
        WHERE l.row_kind = 'district'
        GROUP BY l.period_end, l.province, l.name, x.codes, x.district
        ORDER BY l.period_end, l.province, l.name""")
    dup = con.sql("""SELECT period_end, province, district_code, count(*) FROM agri_credit_district
                     WHERE district_code NOT LIKE '% %' GROUP BY 1,2,3 HAVING count(*) > 2""").fetchall()
    assert not dup, dup

    # ── Places: full fiscal years on the 2023 frame ─────────────────────────
    rows = con.sql("""SELECT fiscal_year, district_code, list(DISTINCT sbp_district ORDER BY sbp_district),
               sum(farm_disbursed_mn), sum(farm_subsistence_mn), sum(nonfarm_disbursed_mn),
               sum(farm_outstanding_mn) FILTER (WHERE outstanding_basis = 'principal'),
               sum(farm_borrowers) FILTER (WHERE borrowers_basis <> 'not stated'),
               sum(farm_above_economic_mn), sum(nonfarm_large_mn)
        FROM agri_credit_district WHERE months = 12 GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()
    by_fy = {}
    for r in rows: by_fy.setdefault(r[0], []).append(r)
    places = []
    for fy, rs in by_fy.items():
        present = {c for r in rs for c in r[1].split()}
        for fyr, codes, sbp, fd, fs, nf, fo, fb, fa, nl in rs:
            keys = codes.split(); base = []
            keys += [code[_norm(ch)] for ch, par in PARENT_BEFORE.items()
                     if code[_norm(par)] in keys and code[_norm(ch)] not in present]
            if len(keys) > 1:
                base.append('SBP reports ' + ', '.join(gname[k] for k in keys) + ' as one unit in this year; '
                            'the figure is for all of them together and is drawn across them, not divided')
            merged = [s for s in sbp if s.lower().startswith('f.r.') or s.lower() == 'lehri']
            if merged:
                base.append('Includes ' + ', '.join(merged) + ', which SBP lists separately')
            # where most of the money is large loans, say that the district may be an office, not the land
            big_farm = (f'{100 * fa / fd:.0f} per cent of farm credit here went to holdings above the economic size; '
                        'SBP does not say how loans are assigned to districts, and large loans appear to be recorded at an office rather than where the land is'
                        if fd and fa is not None and fd >= 1000 and fa / fd >= BOOKED_SHARE else None)
            big_non = (f'{100 * nl / nf:.0f} per cent of non-farm credit here went to large borrowers; '
                       'SBP does not say how loans are assigned to districts, and large loans appear to be recorded at an office rather than where the land is'
                       if nf and nl is not None and nf >= 1000 and nl / nf >= BOOKED_SHARE else None)
            rel = 'split' if len(keys) > 1 else 'exact'
            mk = ' '.join(keys); sk = '; '.join(sbp)
            vals = {'farm_subsistence_mn': (fs, None), 'farm_disbursed_mn': (fd, big_farm),
                    'nonfarm_disbursed_mn': (nf, big_non), 'farm_outstanding_mn': (fo, big_farm),
                    'farm_borrowers': (fb, None),
                    'farm_subsistence_pct': (100 * fs / fd if fd and fd >= 10 and fs is not None else None, None)}
            for k, (v, extra) in vals.items():
                if v is None: continue
                note = '. '.join(base + ([extra] if extra else [])) or None
                places.append(('district', mk, sk, rel, note, GROUP, k, fyr, round(float(v), 3)))
    con.execute("""CREATE TABLE places(level TEXT, map_key TEXT, source_key TEXT, relation TEXT, note TEXT,
                   group_key TEXT, indicator TEXT, year TEXT, value DOUBLE)""")
    con.executemany('INSERT INTO places VALUES (?,?,?,?,?,?,?,?,?)', places)

    for tbl, out in (('agri_credit_district', a.out_district), ('agri_credit_long', a.out_long),
                     ('places', a.out_places)):
        p = pathlib.Path(out); p.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY {tbl} TO '{p.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 12)")
        n = con.sql(f'SELECT count(*) FROM {tbl}').fetchone()[0]
        print(f'  {tbl:22s} {n:>7,} rows  {p.stat().st_size/1e3:7.1f} KB')
    print()
    print(con.sql("""SELECT indicator, count(DISTINCT year) AS years, min(year) AS first, max(year) AS last,
                            count(DISTINCT map_key) AS units, round(min(value),1) AS min_, round(max(value),1) AS max_
                     FROM places GROUP BY 1 ORDER BY 1""").df().to_string(index=False))
    print()
    print(con.sql("""SELECT fiscal_year, count(*) AS sbp_districts, round(sum(farm_disbursed_mn)) AS farm_mn,
                            round(sum(nonfarm_disbursed_mn)) AS nonfarm_mn
                     FROM agri_credit_district WHERE months = 12 GROUP BY 1 ORDER BY 1""").df().to_string(index=False))


if __name__ == '__main__':
    main()
