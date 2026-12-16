"""Render the site's share card, app/assets/img/og-preview.png (1200x630).

The card repeats the landing page: the brand, the one-line pitch and the three
explorer cards with their art and counts, read from app/index.html so the card
says what the page says. It is drawn as HTML and screenshotted by a local
headless Chrome, so it is a manual step, not part of the deploy build:

  python3 scripts/build_og_card.py            # writes og-preview.png
  python3 scripts/build_seo.py                # restamps og:image ?v=

Run build_landing.py first if the counts have changed.
"""
import html, pathlib, re, shutil, subprocess, sys, tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
APP = ROOT / 'app'
OUT = APP / 'assets' / 'img' / 'og-preview.png'
CHROMES = [
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
    '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
    shutil.which('chromium') or '', shutil.which('google-chrome') or '',
]


def cards(index):
    """(accent, svg, title, desc, stat) for each landing card, in page order."""
    out = []
    for m in re.finditer(r'<article class="lcard" data-accent="(\w+)">(.*?)</article>',
                         index, re.S):
        body = m.group(2)
        svg = re.search(r'(<svg.*?</svg>)', body, re.S).group(1)
        title = re.search(r'<h2 class="lcard-title"><a[^>]*>(.*?)</a>', body).group(1)
        desc = re.search(r'<p class="lcard-desc">(.*?)</p>', body, re.S).group(1)
        stat = re.search(r'<div class="lcard-stat">(.*?)</div>', body).group(1)
        out.append((m.group(1), svg, title, desc, stat))
    if len(out) != 3:
        sys.exit(f'expected 3 landing cards, found {len(out)}')
    return out


def page(cs):
    shell = (APP / 'assets/css/shell.css').as_uri()
    mark = (APP / 'assets/img/logo-mark.png').as_uri()
    accent = {'places': 'var(--green-700)', 'economy': 'var(--gold-600)',
              'state': 'var(--teal-700)'}
    arts = ''.join(f'''
    <div class="card" style="--a:{accent[a]}">
      <div class="art">{svg}</div>
      <h2>{t} <span>&rarr;</span></h2>
      <p>{d}</p>
      <div class="stat">{html.escape(html.unescape(s))}</div>
    </div>''' for a, svg, t, d, s in cs)
    return f'''<!DOCTYPE html><html><head><meta charset="utf-8">
<link rel="stylesheet" href="{shell}">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;700;800&display=swap" rel="stylesheet">
<style>
html,body{{margin:0;width:1200px;height:630px;overflow:hidden}}
body{{background:var(--green-900);font-family:'Inter',sans-serif;position:relative;
  background-image:linear-gradient(rgba(255,255,255,.035) 1px,transparent 1px),
  linear-gradient(90deg,rgba(255,255,255,.035) 1px,transparent 1px);background-size:30px 30px}}
body::before,body::after{{content:"";position:absolute;left:0;right:0;height:10px;background:var(--gold-500)}}
body::before{{top:0}} body::after{{bottom:0}}
.top{{position:absolute;left:72px;right:72px;top:62px;display:flex;align-items:center;gap:26px}}
.top img{{width:112px;height:112px;border-radius:4px;flex:none}}
.name{{flex:none}}
.name h1{{margin:0;font-size:56px;line-height:1;font-weight:800;color:var(--gold-400);letter-spacing:-1px;white-space:nowrap}}
.name div{{margin-top:14px;font-size:22px;letter-spacing:3px;text-transform:uppercase;color:rgba(255,255,255,.82);font-weight:500}}
.pitch{{flex:1;min-width:0;text-align:right;font-size:19px;line-height:1.45;color:rgba(255,255,255,.78)}}
.cards{{position:absolute;left:72px;right:72px;top:236px;display:grid;grid-template-columns:repeat(3,1fr);gap:24px}}
.card{{background:#f9f7f0;border-radius:12px;border-top:6px solid var(--a);padding:0 22px 18px;height:338px;
  display:flex;flex-direction:column;box-sizing:border-box}}
.art{{height:132px;display:flex;align-items:center;justify-content:center}}
.art svg{{width:200px;height:auto}}
h2{{margin:6px 0 8px;font-size:25px;font-weight:800;color:var(--green-900)}}
h2 span{{color:var(--a)}}
p{{margin:0;font-size:15px;line-height:22px;max-height:88px;color:#2b3a31;
  display:-webkit-box;-webkit-line-clamp:4;-webkit-box-orient:vertical;overflow:hidden}}
.stat{{font-size:13px;color:#6b7a70;margin-top:auto}}
</style></head><body>
<div class="top"><img src="{mark}" alt="">
  <div class="name"><h1>Pakistan Data Atlas</h1><div>formerly Data Darbar</div></div>
  <div class="pitch">Pakistan&rsquo;s official statistics, by place, by sector and by institution. Every chart downloads as CSV.</div>
</div>
<div class="cards">{arts}
</div></body></html>'''


def main():
    chrome = next((c for c in CHROMES if c and pathlib.Path(c).exists()), None)
    if not chrome:
        sys.exit('no Chrome, Edge or Chromium found')
    cs = cards((APP / 'index.html').read_text(encoding='utf-8'))
    with tempfile.TemporaryDirectory() as tmp:
        src = pathlib.Path(tmp) / 'og.html'
        src.write_text(page(cs), encoding='utf-8')
        shot = pathlib.Path(tmp) / 'og.png'
        subprocess.run([chrome, '--headless=new', '--disable-gpu', '--hide-scrollbars',
                        '--force-device-scale-factor=1', '--allow-file-access-from-files',
                        '--virtual-time-budget=4000', '--window-size=1200,630',
                        f'--screenshot={shot}', src.as_uri()],
                       check=True, capture_output=True)
        shutil.copy(shot, OUT)
    print(f'wrote {OUT.relative_to(ROOT)}')


if __name__ == '__main__':
    main()
