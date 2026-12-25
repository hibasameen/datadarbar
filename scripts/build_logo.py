"""Draw the site's mark, app/assets/img/logo-mark.svg, from the real district map.

A square window onto the 2023 PBS district boundaries, one district in gold
and its neighbours in the brand greens, in a gold frame. Ground outside
Pakistan is left pale, so the mark never draws the national outline.

  python3 scripts/build_logo.py                          # mark, favicon, touch icon
  python3 scripts/build_logo.py --district LAHORE --half 0.6 --out x.svg

Neighbours are coloured so that no two that touch share a green.
"""
import argparse, json, math, pathlib, shutil, subprocess, tempfile

from shapely.geometry import box, shape
from shapely.validation import make_valid

ROOT = pathlib.Path(__file__).resolve().parent.parent
GEO = ROOT / 'app/data/boundaries/pbs_districts_2023.geojson'

GOLD, FRAME, INK = '#e8b92e', '#e8b92e', '#0c3a1e'
GREENS = ['#1e6b3e', '#7aa88c', '#d6e8dc']   # dark, sage, pale
OUTSIDE = '#eef1e6'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--district', default='FAISALABAD')
    ap.add_argument('--half', type=float, default=0.65, help='half-width in degrees')
    ap.add_argument('--dx', type=float, default=0.0, help='shift the window east')
    ap.add_argument('--dy', type=float, default=0.0, help='shift the window north')
    ap.add_argument('--tol', type=float, default=0.012, help='simplify, degrees')
    ap.add_argument('--stroke', type=float, default=1.5)
    ap.add_argument('--frame', type=float, default=3.5)
    ap.add_argument('--out', default=str(ROOT / 'app/assets/img/logo-mark.svg'))
    a = ap.parse_args()

    feats = json.loads(GEO.read_text())['features']
    geoms = {f['properties']['name']: shape(f['geometry']).buffer(0) for f in feats}
    target = next(n for n in geoms if n.split(' DISTRICT')[0] == a.district.upper())
    c = geoms[target].centroid
    k = math.cos(math.radians(c.y))            # degrees of longitude are shorter
    hx, hy = a.half / k, a.half
    cx, cy = c.x + a.dx / k, c.y + a.dy
    win = box(cx - hx, cy - hy, cx + hx, cy + hy)

    S, F = 64.0, a.frame                       # viewBox and frame width
    inner = S - 2 * F

    def xy(x, y):
        return (F + (x - (cx - hx)) / (2 * hx) * inner,
                F + ((cy + hy) - y) / (2 * hy) * inner)

    def path(g):
        polys = [q for q in getattr(g, 'geoms', [g]) if q.geom_type == 'Polygon'
                 and q.area > 1e-5]
        d = []
        for p in polys:
            if p.is_empty or p.geom_type != 'Polygon':
                continue
            for ring in [p.exterior, *p.interiors]:
                pts = [xy(x, y) for x, y in ring.coords]
                d.append('M' + 'L'.join(f'{x:.1f},{y:.1f}' for x, y in pts) + 'Z')
        return ''.join(d)

    shown = {}
    for n, g in geoms.items():
        cut = make_valid(g.simplify(a.tol, preserve_topology=True)).intersection(win)
        if not cut.is_empty and cut.area > (2 * hx) * (2 * hy) * 0.004:
            shown[n] = cut

    # Colouring: neighbours that touch never share a green, and of the greens
    # still allowed the least used so far wins, so the patchwork stays mixed.
    colour = {target: GOLD}
    used = {g: 0 for g in GREENS}
    order = sorted((n for n in shown if n != target), key=lambda n: -shown[n].area)
    for n in order:
        near = {colour[m] for m in colour
                if m != n and shown[m].buffer(1e-3).intersects(shown[n])}
        free = [g for g in GREENS if g not in near] or GREENS
        colour[n] = min(free, key=lambda g: (used[g], GREENS.index(g)))
        used[colour[n]] += 1

    body = [f'<rect x="{F}" y="{F}" width="{inner}" height="{inner}" fill="{OUTSIDE}"/>']
    for n in order + [target]:
        body.append(f'<path d="{path(shown[n])}" fill="{colour[n]}"/>')
    body.append(f'<g fill="none" stroke="{INK}" stroke-width="{a.stroke}" '
                f'stroke-linejoin="round">' +
                ''.join(f'<path d="{path(shown[n])}"/>'
                        for n in order + [target]) + '</g>')
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {S:g} {S:g}" '
           f'role="img" aria-label="Pakistan Data Atlas">'
           f'<rect width="{S:g}" height="{S:g}" fill="{INK}"/>'
           f'<clipPath id="w"><rect x="{F}" y="{F}" width="{inner}" height="{inner}"/></clipPath>'
           f'<g clip-path="url(#w)">{"".join(body)}</g>'
           f'<rect x="{F / 2}" y="{F / 2}" width="{S - F}" height="{S - F}" fill="none" '
           f'stroke="{FRAME}" stroke-width="{F}"/></svg>')
    pathlib.Path(a.out).write_text(svg)
    print(f'{a.out}: {target}, {len(shown)} districts, {len(svg):,} bytes')
    if a.out == str(ROOT / 'app/assets/img/logo-mark.svg'):
        img = ROOT / 'app/assets/img'
        # The favicon gets a dark border outside the gold frame, so it holds
        # its edge on light and dark tab bars alike.
        B = 6
        fav = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="{-B} {-B} {S + 2 * B:g} '
               f'{S + 2 * B:g}"><rect x="{-B}" y="{-B}" width="{S + 2 * B:g}" '
               f'height="{S + 2 * B:g}" rx="5" fill="{INK}"/>'
               + svg.split('>', 1)[1])
        (img / 'favicon.svg').write_text(fav)
        print(f'app/assets/img/favicon.svg: {B}-unit border')
        png(fav, 32, 0, img / 'favicon-32.png')
        png(svg, 180, 14, img / 'apple-touch-icon.png')


def png(svg, size, pad, out):
    """Render the SVG to a square PNG in headless Chrome, `pad` px of the
    header green around it (iOS rounds the corners of a touch icon)."""
    chrome = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'
    if not pathlib.Path(chrome).exists():
        chrome = shutil.which('chromium') or shutil.which('google-chrome')
    inner = size - 2 * pad
    sized = svg.replace('<svg ', f'<svg width="{inner}" height="{inner}" ', 1)
    page = (f'<html><body style="margin:0;background:{INK};width:{size}px;height:{size}px">'
            f'<div style="padding:{pad}px;line-height:0">{sized}</div></body></html>')
    with tempfile.TemporaryDirectory() as tmp:
        src, shot = pathlib.Path(tmp) / 'i.html', pathlib.Path(tmp) / 'i.png'
        src.write_text(page)
        subprocess.run([chrome, '--headless=new', '--disable-gpu', '--hide-scrollbars',
                        '--force-device-scale-factor=1', f'--window-size={size},{size}',
                        f'--screenshot={shot}', src.as_uri()], check=True, capture_output=True)
        shutil.copy(shot, out)
    print(f'{out.relative_to(ROOT)}: {size}px')


if __name__ == '__main__':
    main()
