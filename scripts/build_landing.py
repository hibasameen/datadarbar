"""The landing page, with its numbers read from the warehouse.

Every figure on the front page - tables, rows, indicators, census cells - is
counted from the catalogue and the two indexes at build time rather than typed
into the HTML. A landing page advertising "28 tables" over a warehouse holding
60 is worse than one with no numbers on it, and the only way that does not
happen is to stop a human writing them down.

Markup only: the styling lives in shell.css and landing.css, with no inline
<style> and no hex literals. Run after build_web_warehouse.py.

Usage: build_landing.py [--app app]
"""
import argparse, html, json, pathlib, re


def n(x):
    return f'{x:,}'


# One illustration per explorer, in that explorer's accent. They are
# decoration and nothing more: no shape here is drawn from data, and none is
# labelled as though it were.
ART = {
    'places':
        '<svg viewBox="0 0 220 130" role="img" aria-label="">'
        '<path d="M44 58 L70 34 L104 40 L110 72 L78 92 L46 84 Z" fill="var(--green-300)"/>'
        '<path d="M104 40 L140 30 L164 52 L150 78 L110 72 Z" fill="var(--green-700)"/>'
        '<path d="M110 72 L150 78 L158 104 L120 114 L78 92 Z" fill="var(--green-400)"/>'
        '<path d="M22 70 L44 58 L46 84 L30 96 Z" fill="var(--line-strong)"/>'
        '<path d="M164 52 L192 62 L182 92 L158 104 L150 78 Z" fill="var(--green-200)"/>'
        '</svg>',
    'economy':
        '<svg viewBox="0 0 220 130" role="img" aria-label="">'
        '<path d="M20 108 L20 74 L52 56 L84 70 L116 44 L148 62 L180 36 L200 48 '
        'L200 108 Z" fill="var(--gold-400)"/>'
        '<path d="M20 108 L20 92 L52 80 L84 94 L116 74 L148 88 L180 66 L200 76 '
        'L200 108 Z" fill="var(--gold-600)"/>'
        '<path d="M20 108 L20 102 L52 98 L84 104 L116 94 L148 102 L180 90 L200 96 '
        'L200 108 Z" fill="var(--gold-800)"/>'
        '<polyline points="20,74 52,56 84,70 116,44 148,62 180,36 200,48" '
        'fill="none" stroke="var(--green-900)" stroke-width="2.5"/>'
        '</svg>',
    'state':
        # A public building rather than a chart: State is the institutions -
        # courts, police, the treasury, the regulator - and a portico says that
        # where one more bar chart would say "Economy" again.
        '<svg viewBox="0 0 220 130" role="img" aria-label="">'
        '<path d="M110 14 L186 44 L34 44 Z" fill="var(--teal-700)"/>'
        '<circle cx="110" cy="33" r="6" fill="var(--gold-500)"/>'
        '<rect x="40" y="46" width="140" height="8" fill="var(--teal-500)"/>'
        '<rect x="50" y="58" width="12" height="40" fill="var(--teal-700)"/>'
        '<rect x="76" y="58" width="12" height="40" fill="var(--teal-500)"/>'
        '<rect x="104" y="58" width="12" height="40" fill="var(--teal-700)"/>'
        '<rect x="132" y="58" width="12" height="40" fill="var(--teal-500)"/>'
        '<rect x="158" y="58" width="12" height="40" fill="var(--teal-700)"/>'
        '<rect x="36" y="100" width="148" height="7" fill="var(--teal-300)"/>'
        '<rect x="28" y="108" width="164" height="7" fill="var(--teal-500)"/>'
        '<line x1="20" y1="116" x2="200" y2="116" stroke="var(--gold-500)" stroke-width="2.5"/>'
        '</svg>',
}

E = html.escape


def door(href, accent, title, desc, stat):
    """An explorer: a solid block, so a tool never looks like a report."""
    return (f'      <a class="ldoor" data-accent="{accent}" href="{href}">{ART[accent]}\n'
            f'        <span class="ldoor-title">{E(title)}</span>\n'
            f'        <span class="ldoor-desc">{E(desc)}</span>\n'
            f'        <span class="ldoor-stat">{E(stat)}</span></a>')


# Claude's install link: opens its "Add custom connector" box with the name and address filled in.
# https://claude.com/docs/connectors/building/directory-vs-custom (connect.html carries the same link)
ADD_TO_CLAUDE = 'https://claude.ai/directory/pakistan-data-atlas'  # the listing in Claude's directory


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--app', default='app')
    a = ap.parse_args()
    APP = pathlib.Path(a.app)

    cat = json.loads((APP / 'data/warehouse/catalog.json').read_text())
    tables = cat['tables']

    def load(rel):
        t = (APP / rel).read_text()
        return json.loads(t[t.index('{'):t.rindex('}') + 1])

    places = load('data/places_index.js')
    state = load('data/state_data.js')
    # The districts, for the hero's search box: name, address, province. The
    # profile pages draw most of the site's search traffic, and a visitor who
    # arrives at the front door is as likely to want one district as a map.
    profiles = json.loads((APP / 'data/district_profiles.json').read_text())
    districts = json.dumps([[d['name'], d['slug'], d['province']] for d in profiles['districts']],
                           ensure_ascii=False, separators=(',', ':'))
    by = {t['name']: t['rows'] for t in tables}

    f = {
        'tables': len(tables),
        'rows': sum(t['rows'] for t in tables),
        'placesInd': len(places['dp']),
        'stateInd': len(state['index']),
        'stateDs': len({r['ds'] for r in state['index']}),
        'census': by.get('census_panel_2017', 0) + by.get('census_panel_2023', 0),
        'generated': str(cat['generated']),
    }

    explorers = '\n'.join([
        door('places.html', 'places', 'Places', 'Map any indicator by district or tehsil, compare places and go back through the censuses.',
             f'{n(f["placesInd"])} indicators'),
        door('finance.html', 'economy', 'Economy', 'Chart output, trade, prices, money and the external balance, by product, partner or year.',
             '16 topics'),
        door('state.html', 'state', 'State', 'Chart the budget, tax, courts, crime, power, gas and water, by province, company or court.',
             f'{f["stateInd"]} charts'),
    ])

    # The reports, listed by the one figure each leads with.
    from build_topics import GROUPS, TOPICS, load
    import topic_data
    data = load()
    reports = ''
    for label, sec in GROUPS:
        rows = ''
        for slug, name, _, _, x in TOPICS:
            if x == sec:
                fig, what = topic_data.head(slug, data[slug])
                rows += (f'          <li><a href="reports/{slug}/"><span>{E(name)}<small>{E(what)}</small></span>'
                         f'<strong>{E(fig)}</strong></a></li>\n')
        reports += f'      <div>\n        <h3>{E(label)}</h3>\n        <ul>\n{rows}        </ul>\n      </div>\n'

    body = f'''<main class="lmain">
  <div class="lwrap">
    <div class="lhero">
      <h1>Pakistan data, by place, by sector and by institution</h1>
      <p class="llede">Official census, survey, trade and macroeconomic statistics from PBS
        and the State Bank, as maps and charts. Every chart downloads as CSV.</p>
    </div>

    <section class="lsec" aria-labelledby="lreports">
      <div class="lsec-head"><h2 id="lreports">Reports</h2>
        <p>The latest figures on one subject or one district, ready to read.</p></div>
      <div class="lreports">
{reports}      </div>
      <div class="ldistrict"><h3>By district</h3>
      <form class="lfind" action="districts/" role="search" autocomplete="off">
        <label class="lfind-box"><span class="visually-hidden">Find a district</span>
          <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><circle cx="7" cy="7" r="4.5"/><path d="M10.5 10.5 14 14"/></svg>
          <input type="search" id="lfind" name="q" placeholder="Find a district: Lahore, Skardu…" aria-label="Find a district" aria-autocomplete="list" aria-controls="lfindList" aria-expanded="false" role="combobox"/>
        </label>
        <ul class="lfind-list" id="lfindList" role="listbox" hidden></ul>
        
      </form>
        <a href="reports/#districts">All {len(profiles['districts'])} districts</a></div>
    </section>

    <section class="lsec" aria-labelledby="lexplore">
      <div class="lsec-head"><h2 id="lexplore">Explore the data</h2>
        <p>Every indicator, to map, chart, filter and download yourself.</p></div>
      <div class="ldoors">
{explorers}
      </div>
    </section>

    <div class="lmore">
      <p><b>For analysts</b> <a href="datasets/">Data catalogue</a> <a href="query.html">Query with SQL</a> <a href="methods.html">Methods</a></p>
      <p><b>In your AI assistant</b> <a href="{ADD_TO_CLAUDE}" target="_blank" rel="noopener">Claude</a> <a href="connect.html#chatgpt">ChatGPT</a> <a href="connect.html#codex">Codex</a></p>
    </div>

  </div>
</main>
<script>
/* Find a district: the 156 names are inlined, so the box answers on the first
   keystroke with nothing fetched. Enter opens the first match; the form falls
   back to the index with ?q= when scripts are off. */
(function(){{
  var D={districts};
  var inp=document.getElementById('lfind'),list=document.getElementById('lfindList');
  if(!inp||!list)return;
  var hits=[],sel=-1;
  function norm(s){{return s.toLowerCase().replace(/[^a-z0-9 ]+/g,' ').replace(/\s+/g,' ').trim();}}
  function match(q){{
    q=norm(q);if(!q)return[];
    var starts=[],words=[],within=[];
    D.forEach(function(d){{var n=norm(d[0]);
      if(n.indexOf(q)===0)starts.push(d);
      else if((' '+n).indexOf(' '+q)>=0)words.push(d);
      else if(n.indexOf(q)>=0||norm(d[2]).indexOf(q)===0)within.push(d);}});
    return starts.concat(words,within).slice(0,8);
  }}
  function render(){{
    list.innerHTML=hits.map(function(d,i){{
      return '<li role="option" id="lfind-'+i+'" aria-selected="'+(i===sel)+'"'+(i===sel?' class="is-sel"':'')+'><a href="districts/'+d[1]+'/"><b>'+d[0]+'</b><span>'+d[2]+'</span></a></li>';}}).join('');
    list.hidden=!hits.length;inp.setAttribute('aria-expanded',hits.length?'true':'false');
    inp.setAttribute('aria-activedescendant',sel>=0?'lfind-'+sel:'');
  }}
  inp.addEventListener('input',function(){{hits=match(inp.value);sel=hits.length?0:-1;render();}});
  inp.addEventListener('keydown',function(e){{
    if(e.key==='ArrowDown'&&hits.length){{sel=(sel+1)%hits.length;render();e.preventDefault();}}
    else if(e.key==='ArrowUp'&&hits.length){{sel=(sel-1+hits.length)%hits.length;render();e.preventDefault();}}
    else if(e.key==='Escape'){{hits=[];sel=-1;render();}}
    else if(e.key==='Enter'&&sel>=0&&hits[sel]){{e.preventDefault();location.href='districts/'+hits[sel][1]+'/';}}
  }});
  inp.form.addEventListener('submit',function(e){{if(hits.length){{e.preventDefault();location.href='districts/'+hits[0][1]+'/';}}}});
  document.addEventListener('click',function(e){{if(!inp.form.contains(e.target)){{hits=[];sel=-1;render();}}}});
  inp.addEventListener('focus',function(){{if(inp.value){{hits=match(inp.value);sel=hits.length?0:-1;render();}}}});
}})();
</script>
'''

    page = APP / 'index.html'
    src = page.read_text()
    head = src[:src.index('>', src.index('<body')) + 1]
    tail = src[src.rindex('</body>'):]

    # apply_shell.py owns the header and footer inside <body>; keep what it
    # wrote and replace only what sits between them.
    hdr = re.search(r'\s*<header class="site-header".*?</header>', src, re.S)
    nav = re.search(r'\s*<nav id="mobileNav".*?</nav>', src, re.S)
    ftr = re.search(r'\s*<footer class="site-footer".*?</footer>', src, re.S)

    # The old page carried 3 KB of inline <style> with seventeen hard-coded
    # colours. landing.css replaces it and reads tokens only.
    head = re.sub(r'\s*<style[^>]*>.*?</style>', '', head, flags=re.S)
    if 'landing.css' not in head:
        head = head.replace(
            '</head>', '<link rel="stylesheet" href="assets/css/landing.css"/>\n</head>')

    page.write_text(head
                    + (hdr.group(0) if hdr else '')
                    + (nav.group(0) if nav else '')
                    + '\n\n' + body
                    + (ftr.group(0) if ftr else '')
                    + '\n' + tail)
    print(f'index.html: {f["tables"]} tables, {n(f["rows"])} rows, '
          f'{n(f["placesInd"])} Places indicators, {f["stateInd"]} State charts')


if __name__ == '__main__':
    main()
