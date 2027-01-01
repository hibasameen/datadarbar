"""The topic pages: every chart is complete, every district resolves, and the
figures add up to what the sources publish."""
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
APP = ROOT / 'app'


def spec(slug):
    s = (APP / 'reports' / slug / 'index.html').read_text()
    return json.loads(re.search(r'id="tpSpec">(.*?)</script>', s, re.S)[1])


def slugs():
    from build_topics import TOPICS
    return [t[0] for t in TOPICS]


def test_the_index_lists_every_report():
    index = (APP / 'reports/index.html').read_text()
    assert set(re.findall(r'href="/reports/([a-z]+)/"', index)) == set(slugs())


def test_homepage_cards_open_explorers_only():
    home = (APP / 'index.html').read_text()
    cards = home[home.index('class="lcards"'):home.index('class="lshelf"')]
    hrefs = re.findall(r'href="([^"]+)"', cards)
    assert hrefs and all(re.match(r'(places|finance|state)\.html', h) for h in hrefs), hrefs


@pytest.mark.parametrize('slug', slugs())
def test_charts_and_districts_line_up(slug):
    figs = {f['id']: f for f in spec(slug)['figs']}
    for f in figs.values():
        assert all(len(v) == len(f['l']) for v in f['v']) and len(f['v']) == len(f['s']), f['id']
    path = APP / 'reports' / slug / 'districts.json'
    if not path.exists():
        return
    known = {d['slug'] for d in json.loads((APP / 'data/district_profiles.json').read_text())['districts']}
    for d, rec in json.loads(path.read_text()).items():
        assert d in known, d
        assert rec['k'], f'{d}: no headline figures'
        for i, x in rec['f'].items():
            f = figs[i]
            assert len(x['v']) == len(x.get('s') or f['s']), f'{d} {i}'
            assert all(len(v) == len(f['l']) for v in x['v']), f'{d} {i}'
            if f['u'] == '%':
                assert all(a is None or -0.05 <= a <= 100.05 for v in x['v'] for a in v), f'{d} {i}'


def test_literacy_reproduces_the_published_rates():
    f = {x['id']: x for x in spec('education')['figs']}['time']
    assert f['v'] == [[54.8, 67.8, 68.0], [32.0, 49.7, 52.8]]


def test_divided_districts_show_their_own_census_figures():
    """Kohistan, Chitral, Kalat, Killa Abdullah and Loralai were divided after
    2017; the profiles must add to the census, counting nobody twice."""
    ds = json.loads((APP / 'data/district_profiles.json').read_text())['districts']
    total = lambda k: sum(d['values'][k]['v'] for d in ds if k in d['values'])
    assert total('pop') == 241_499_431
    assert total('literate') == 104_148_094
    assert total('oos') == 25_373_381


def test_education_and_health_reproduce_published_figures():
    f = {x['id']: x for x in spec('education')['figs']}
    assert f['why']['v'] == [[24.8, 7.7], [31.7, 7.3]]                      # Census 2023, table 12
    h = {x['id']: x for x in spec('health')['figs']}
    punjab, sindh = h['nutprov']['v'][0][:2]
    assert abs(punjab - 31.5) < 1 and abs(sindh - 50) < 1                     # MICS 2017-18 and 2018-19
    assert abs(h['matprov']['v'][0][1] - 71) < 1


def test_moved_reports_send_readers_on():
    from build_topics import MOVED
    for old, new in MOVED.items():
        page = (APP / 'reports' / old / 'index.html').read_text()
        assert f'url={new}' in page and not (APP / 'reports' / old / 'districts.json').exists()
        target, _, frag = new.partition('#')
        assert f'id="{frag}"' in (APP / target.strip('/') / 'index.html').read_text()
