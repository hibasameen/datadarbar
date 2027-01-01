"""Own figures for districts divided since 2017, where the source has them.

place_indicators carries the curated census groups on the 2017 frame, because
they are read beside 2017: Kohistan's one figure stands on Kolai Palas, Upper
and Lower Kohistan alike. Census 2023 and the Economic Census 2023 publish each
of the new districts separately, so a profile should print its own figure.

`own_figures` recomputes each indicator from the published tables for every
district, and refuses to run unless the recomputation returns the warehouse's
own value for the districts that were never divided. Only the divided ones are
then replaced.
"""

# Shares the warehouse took from PBS's printed figure in some districts and
# computed in others, so the recomputation is only expected to come this close.
TOLERANCE = {'urban_proportion': 3.5, 'pct_services': 1.0}
ALL, M, F = 'all', 'male', 'female'


def _ratio(a, b):
    return None if a is None or not b else 100 * a / b


def own_figures(q, tbl):
    """{(group, indicator, year): {code: value}} for every 2023 district."""
    T = {}
    for c, t, ind, col, loc, sex, v in q(f"""SELECT map_key, table_id, indicator, col_label, locality, sex, value
            FROM {tbl('census_panel_2023')} WHERE unit_type='district' AND table_id IN ('1','5','12','13','14')"""):
        if t == '13':
            if ind != '5 & ABOVE':
                continue
            ind = col.replace('EDUCATIONAL ATTAINMENT / ', '')
        T.setdefault(c, {})[(t, ind, loc, sex)] = v
    out = {}

    def add(g, ind, code, v, y='2023'):
        if v is not None:
            out.setdefault((g, ind, y), {})[code] = v

    for c, d in T.items():
        t1 = lambda i, loc=ALL: d.get(('1', i, loc, ALL))
        for ind, col in (('pop_total', 'POPULATION-2023 / ALL SEXES'), ('pop_male', 'POPULATION-2023 / MALE'),
                         ('pop_female', 'POPULATION-2023 / FEMALE'), ('annual_growth_rate', '2017-2023 AVERAGE ANNUAL G.RATE'),
                         ('area_sq_km', 'AREA SQ.K.M'), ('density_per_sq_km', 'POPULATION-2023 / POPULATION DENSITY PER SQ.K.M'),
                         ('avg_household_size', 'POPULATION-2023 / AVERAGE H.HOLD SIZE'), ('sex_ratio', 'POPULATION-2023 / SEX RATIO')):
            add('demographics', ind, c, t1(col))
        # table 5 counts by locality, a little under table 1's headline total
        people, rural, town = (d.get(('5', 'ALL AGES', loc, ALL)) for loc in (ALL, 'rural', 'urban'))
        add('urbanRural', 'rural_all', c, rural)
        add('urbanRural', 'urban_all', c, town)
        add('demographics', 'urban_proportion', c, _ratio(town or 0, people))
        for sfx, sex in (('all', ALL), ('female', F), ('male', M)):
            t12 = lambda i: d.get(('12', i, ALL, sex))
            add('literacy', f'literacy_ratio_{sfx}', c, _ratio(t12('Literate >=10'), t12('Population >=10')))
            t14 = lambda i: d.get(('14', i, ALL, sex))
            tail = '' if sex == ALL else '_' + sfx
            emp, un, pop = t14('Employed'), t14('Unemployed'), t14('Population')
            if emp is not None and un is not None:
                add('employment', 'lfpr' + tail, c, _ratio(emp + un, pop))
                add('employment', 'unemployment_rate' + tail, c, _ratio(un, emp + un))
            if sex != ALL:
                out_of = t12('Out of School Children (5-16)')
                # the definition in etl/census2023_schooling_by_sex.py
                enrolled = sum(t12('Enrolment ' + x) or 0 for x in ('Primary', 'Middle', 'Matric'))
                add('censusSchooling', f'out_of_school_5_16_{sfx}', c, out_of, None)
                if out_of is not None:
                    add('censusSchooling', f'in_school_5_16_{sfx}', c, _ratio(enrolled, enrolled + out_of), None)
        t12 = lambda i: d.get(('12', i, ALL, ALL))
        add('literacy', 'literate_all', c, t12('Literate >=10'))
        add('censusSchooling', 'out_of_school_5_16', c, t12('Out of School Children (5-16)'), None)
        t13 = lambda i: d.get(('13', i, ALL, ALL)) or 0
        tot, grad = t13('TOTAL'), t13('GRADUATE (2 YEARS)') + t13('GRADUATE (4 YEARS)')
        add('education', 'pct_never_attended', c, _ratio(t13('NEVER ATTENDED'), tot))
        add('education', 'pct_graduate', c, _ratio(grad, tot))
        add('education', 'pct_matric_plus', c, _ratio(
            t13('MATRIC') + t13('INTERMEDIATE') + grad + t13('MASTERS') + t13('M.Phil / Ph.D'), tot))
        t14 = lambda i: d.get(('14', i, ALL, ALL)) or 0
        emp = t14('Employed')
        add('employment', 'worked', c, emp or None)
        add('employment', 'pct_paid_employee', c, _ratio(t14('Paid Employee'), emp))
        add('employment', 'pct_self_employed', c, _ratio(t14('Employer') + t14('Own Account (Agri)') + t14('Own Account (Non-A)'), emp))
        add('employment', 'pct_unpaid_family', c, _ratio(t14('Unpaid F.Helper (agri)') + t14('Unpaid F.Helper (Non-A)'), emp))
    return out


def replace_shared(cell, footprint, meta, q, tbl, log=print):
    """Put own figures on the divided districts, in place."""
    own = own_figures(q, tbl)
    for c, d, est, wf in q(f"SELECT district_code, district, establishments, workforce FROM {tbl('econ_census_2023_district')}"):
        for ind, v in (('total_establishments', est), ('total_workforce', wf), ('avg_workers_per_est', wf / est if est else None)):
            if c and v is not None:
                own.setdefault(('econCensus', ind, None), {})[c] = v
    sector = {}
    for c, sec, est in q(f"SELECT district_code, psic_section, establishments FROM {tbl('econ_census_2023_psic')}"):
        name = {'A': 'agriculture', 'B': 'mining', 'C': 'manufacturing', 'F': 'construction', 'G': 'trade', None: 'other'}.get(sec, 'services')
        sector.setdefault(c, {}).setdefault(name, 0)
        sector[c][name] += est or 0
    for c, d in sector.items():
        tot = own[('econCensus', 'total_establishments', None)].get(c)
        for name in ('manufacturing', 'trade', 'services'):
            if c and tot:
                own.setdefault(('econCensus', 'pct_' + name, None), {})[c] = 100 * d.get(name, 0) / tot
    done, kept = 0, []
    for key, mine in own.items():
        have, fp = cell.get(key, {}), footprint.get(key, {})
        if not fp:
            continue
        check = [(c, v, mine[c]) for c, v in have.items() if c not in fp and c in mine]
        off = [x for x in check if abs(x[1] - x[2]) > max(TOLERANCE.get(key[1], 0.011), 1e-4 * abs(x[1]))]
        if len(check) < 100 or len(off) > 0:
            kept.append((key, len(check), off[:3]))
            continue
        for c in [c for c in fp if c in mine]:
            have[c] = round(mine[c], 2)
            del fp[c]
            done += 1
            meta.pop((key[0], c), None)
    log(f'  divided districts: {done} figures replaced by the district\'s own')
    for k in kept:
        log('  left combined, the tables do not reproduce it:', k)
