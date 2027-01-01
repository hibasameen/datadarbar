/* Pakistan Data Atlas: the topic pages.
   Draws each chart from the figures printed on the page, and redraws them for
   the district the reader picks, in the list or on the map. A district's rates
   are drawn over the country's (dashed line, or a tick on a bar); its counts
   stand alone. ?d=<district> opens the page on that district. */
(function () {
  var spec = JSON.parse(document.getElementById('tpSpec').textContent);
  var pick = document.getElementById('tpPick'), factsEl = document.getElementById('tpFacts'), prof = document.getElementById('tpProfile');
  var places = null, now = '', NS = 'http://www.w3.org/2000/svg';
  var tip = document.createElement('div'); tip.className = 'tp-tip'; tip.hidden = true; document.body.appendChild(tip);

  function el(n, a, txt) { var e = document.createElementNS(NS, n); for (var k in a) e.setAttribute(k, a[k]); if (txt != null) e.textContent = txt; return e; }
  function h(n, cls, txt) { var e = document.createElement(n); if (cls) e.className = cls; if (txt != null) e.textContent = txt; return e; }
  function num(v, dp) { return v == null ? '–' : v.toLocaleString('en-GB', { minimumFractionDigits: dp, maximumFractionDigits: dp }).replace('-', '−'); }
  function short(v) {
    var a = Math.abs(v), t = a >= 1e6 ? [1e6, 'm'] : a >= 1e4 ? [1e3, 'k'] : [1, ''];
    return String(+(v / t[0]).toFixed(2)).replace('-', '−') + t[1];
  }
  function ticks(lo, hi) {
    if (hi === lo) hi = lo + 1;
    var s = Math.pow(10, Math.floor(Math.log10(hi - lo))), m = [0.2, 0.5, 1, 2, 5, 10];
    for (var i = 0; i < m.length; i++) if ((hi - lo) / (s * m[i]) <= 5) { s *= m[i]; break; }
    var out = []; for (var k = Math.floor(lo / s + 1e-9); k <= Math.ceil(hi / s - 1e-9); k++) out.push(+(k * s).toPrecision(12));
    return out;
  }

  function showTip(ev, f, i, v, names, ref) {
    tip.textContent = ''; tip.appendChild(h('b', '', f.l[i]));
    v.forEach(function (s, k) {
      var p = h('p'); p.appendChild(h('i', 's' + k)); p.appendChild(document.createTextNode(names[k] + ' ')); p.appendChild(h('strong', '', s[i] == null ? 'no figure' : num(s[i], f.dp) + f.u)); tip.appendChild(p);
      if (ref && ref[k][i] != null) tip.appendChild(h('p', 'ref', 'Pakistan ' + num(ref[k][i], f.dp) + f.u));
    });
    tip.hidden = false;
    var w = tip.offsetWidth, x = Math.min(ev.clientX + 14, innerWidth - w - 8);
    tip.style.left = Math.max(8, x) + 'px'; tip.style.top = Math.max(8, ev.clientY - tip.offsetHeight - 12) + 'px';
  }
  function hideTip() { tip.hidden = true; }

  function plot(box, f, v, names, ref) {
    var W = Math.max(280, box.clientWidth), all = [].concat.apply([], v.concat(ref || [])).filter(function (z) { return z != null; });
    box.textContent = ''; box.style.minHeight = f.kind === 'hbar' ? '0' : '';
    if (!all.length) { box.appendChild(h('p', 'tp-none', 'No figure for this district.')); return; }
    var svg = el('svg', { width: W, role: 'img', 'aria-label': f.cap }), n = f.l.length, S = v.length, t = ticks(Math.min(0, Math.min.apply(0, all)), Math.max.apply(0, all)), lo = t[0], hi = t[t.length - 1];
    function hit(x, y, w, hh, i) {
      var r = el('rect', { x: x, y: y, width: w, height: hh, class: 'hit' });
      r.addEventListener('pointermove', function (e) { showTip(e, f, i, v, names, ref); }); r.addEventListener('pointerdown', function (e) { showTip(e, f, i, v, names, ref); });
      svg.appendChild(r);
    }
    if (f.kind === 'hbar') {
      var L = Math.min(210, W * 0.42), R = 62, bh = S > 1 ? 10 : 15, row = S * (bh + 2) + 12, H = n * row + 4, X = function (a) { return L + (a - lo) / (hi - lo) * (W - L - R); };
      svg.setAttribute('height', H);
      f.l.forEach(function (lab, i) {
        var top = 4 + i * row, words = lab.split(' '), lines = [''], max = L / 6.6;
        words.forEach(function (w) { var k = lines.length - 1; if ((lines[k] + ' ' + w).trim().length > max && lines[k]) lines.push(w); else lines[k] = (lines[k] + ' ' + w).trim(); });
        lines.slice(0, 2).forEach(function (ln, k) { svg.appendChild(el('text', { x: L - 8, y: top + (row - 12) / 2 + 4 + (k - (Math.min(lines.length, 2) - 1) / 2) * 12, 'text-anchor': 'end', class: 'lab' }, ln)); });
        v.forEach(function (s, k) {
          var y = top + k * (bh + 2);
          if (s[i] == null) { svg.appendChild(el('text', { x: L + 4, y: y + bh - 1 }, 'no figure')); return; }
          svg.appendChild(el('rect', { class: 's' + k, x: L, y: y, width: Math.max(1, X(s[i]) - L), height: bh, rx: 2 }));
          if (ref && ref[k][i] != null) svg.appendChild(el('rect', { class: 'mark', x: X(ref[k][i]) - 1, y: y - 1, width: 2, height: bh + 2 }));
          // values in a column of their own: beside the tick they read as Pakistan's
          svg.appendChild(el('text', { x: W - 4, y: y + bh - 1, 'text-anchor': 'end', class: 'val' }, num(s[i], f.dp)));
        });
        hit(0, top - 5, W, row, i);
      });
    } else {
      var H2 = 230, l2 = 46, r2 = 16, T = 10, B = 26, y2 = function (a) { return T + (hi - a) / (hi - lo) * (H2 - T - B); }, slot = (W - l2 - r2) / n;
      var xs = f.x, x2 = xs ? function (i) { return l2 + 12 + (xs[i] - xs[0]) / (xs[n - 1] - xs[0]) * (W - l2 - r2 - 24); } : function (i) { return l2 + slot * (i + 0.5); };
      svg.setAttribute('height', H2);
      t.forEach(function (a) { svg.appendChild(el('line', { class: a === 0 ? 'zero' : 'grid', x1: l2, x2: W - r2, y1: y2(a), y2: y2(a) })); svg.appendChild(el('text', { x: l2 - 7, y: y2(a) + 4, 'text-anchor': 'end' }, short(a))); });
      // labels from the last back, skipping any that would touch the one before
      var edge = W + 99, wide = Math.max.apply(0, f.l.map(function (z) { return z.length; })) * 7.2;
      for (var i = n - 1; i >= 0; i--) {
        var c = Math.min(x2(i), W - wide / 2); if (c + wide / 2 + 10 > edge || c - wide / 2 < 0) continue;
        svg.appendChild(el('text', { x: c, y: H2 - 7, 'text-anchor': 'middle' }, f.l[i])); edge = c - wide / 2;
      }
      if (f.kind === 'bar') {
        var gw = Math.min(slot * 0.8, 26 * S), bw = gw / S;
        v.forEach(function (s, k) { s.forEach(function (a, j) {
          if (a == null) return; var bx = x2(j) - gw / 2 + k * bw, w = Math.max(1, bw - (slot > 6 ? 2 : 0.5));
          svg.appendChild(el('rect', { class: 's' + k, x: bx, y: Math.min(y2(a), y2(0)), width: w, height: Math.max(0.5, Math.abs(y2(a) - y2(0))), rx: w > 6 ? 2 : 0 }));
          if (ref && ref[k][j] != null) svg.appendChild(el('rect', { class: 'mark', x: bx - 1, y: y2(ref[k][j]) - 1, width: w + 2, height: 2 }));
        }); });
      } else {
        var path = function (s) { var d = '', pen = false; s.forEach(function (a, j) { if (a == null) { pen = false; return; } d += (pen ? 'L' : 'M') + x2(j).toFixed(1) + ' ' + y2(a).toFixed(1); pen = true; }); return d; };
        if (ref) ref.forEach(function (s, k) { svg.appendChild(el('path', { class: 'ref s' + k, d: path(s) })); });
        v.forEach(function (s, k) {
          svg.appendChild(el('path', { class: 's' + k, d: path(s) }));
          s.forEach(function (a, j) { if (a != null && (n <= 30 || ((s[j - 1] == null) && (s[j + 1] == null)))) svg.appendChild(el('circle', { class: 's' + k, cx: x2(j), cy: y2(a), r: n > 16 ? 3 : 4 })); });
        });
      }
      for (var m = 0; m < n; m++) { var a0 = m ? (x2(m - 1) + x2(m)) / 2 : l2, a1 = m < n - 1 ? (x2(m) + x2(m + 1)) / 2 : W - r2; hit(a0, T, Math.max(1, a1 - a0), H2 - T, m); }
    }
    svg.addEventListener('pointerleave', hideTip); box.appendChild(svg);
  }

  function grid(box, f, v, names, ref, who) {
    var tb = h('table', 'cols tp-table'), hd = h('tr'), b = h('tbody'); tb.appendChild(h('caption', '', f.cap + ', ' + who));
    hd.appendChild(h('th')); names.forEach(function (s) { hd.appendChild(h('th', 'num', s)); }); if (ref) names.forEach(function (s) { hd.appendChild(h('th', 'num', (names.length > 1 ? s + ', ' : '') + 'Pakistan')); });
    var th = h('thead'); th.appendChild(hd); tb.appendChild(th);
    f.l.forEach(function (l, i) { var r = h('tr'), c = h('th', '', l); c.scope = 'row'; r.appendChild(c); v.concat(ref || []).forEach(function (s) { r.appendChild(h('td', 'num', num(s[i], f.dp))); }); b.appendChild(r); });
    tb.appendChild(b); var w = h('div', 'table-scroll'); w.tabIndex = 0; w.appendChild(tb); box.textContent = ''; box.appendChild(w);
  }

  function nameOf(s) { var o = pick && pick.querySelector('option[value="' + s + '"]'); return o ? o.textContent : ''; }

  function draw(tables) {
    var P = now && places && places[now];
    spec.figs.forEach(function (f) {
      var box = document.querySelector('[data-fig="' + f.id + '"]'), d = P && P.f[f.id], own = d && d.v, names = own && d.s || f.s, ref = own && f.cmp ? f.v : null, v = own || f.v;
      var who = own ? nameOf(now) : f.who;
      box.querySelector('.tp-who').textContent = who; box.classList.toggle('is-national', !!(P && !own));
      var key = box.querySelector('.tp-key'); key.textContent = '';
      if (names.length > 1 || ref) names.forEach(function (s, k) { var z = h('span'); z.appendChild(h('i', 's' + k)); z.appendChild(document.createTextNode(s)); key.appendChild(z); });
      if (ref) { var z = h('span'); z.appendChild(h('i', f.kind === 'line' ? 'dash' : 'mark')); z.appendChild(document.createTextNode(d.s ? 'Median company' : 'Pakistan')); key.appendChild(z); }
      box.querySelector('.tp-fnote').textContent = [own && d.note, f.note].filter(Boolean).join(' ');
      plot(box.querySelector('.tp-plot'), f, v, names, ref);
      if (tables) grid(box.querySelector('.tp-data'), f, v, names, ref, who);
    });
  }

  function facts(rows) { factsEl.textContent = ''; rows.forEach(function (r) { var d = h('div'), dd = h('dd', '', r[1]); dd.appendChild(h('small', '', r[2])); d.appendChild(h('dt', '', r[0])); d.appendChild(dd); factsEl.appendChild(d); }); }

  function choose(slug, push) {
    if (slug && !nameOf(slug)) slug = '';
    function go() {
      now = slug; if (pick) pick.value = slug;
      facts(slug ? places[slug].k : spec.facts);
      if (prof) { prof.hidden = !slug; if (slug) { prof.href = prof.getAttribute('data-base') + slug + '/'; prof.textContent = nameOf(slug) + ' district profile'; } }
      document.querySelectorAll('.tp-map a').forEach(function (a) { var on = !!slug && a.getAttribute('data-d') === slug; a.classList.toggle('is-on', on); if (on) a.parentNode.appendChild(a); });
      document.title = (slug ? nameOf(slug) + ': ' : '') + spec.title;
      if (push) try { history.replaceState(null, '', location.pathname + (slug ? '?d=' + slug : '')); } catch (e) { /* a sandboxed frame */ }
      draw(true);
    }
    if (!slug || places) return go();
    fetch('districts.json').then(function (r) { if (!r.ok) throw r; return r.json(); }).then(function (j) { places = j; go(); })
      .catch(function () { if (pick) pick.value = now; factsEl.textContent = 'The district figures did not load. Try again.'; });
  }

  if (prof) prof.setAttribute('data-base', prof.getAttribute('href'));
  if (pick) {
    pick.addEventListener('change', function () { choose(pick.value, true); });
    document.querySelectorAll('.tp-map a').forEach(function (a) {
      a.addEventListener('click', function (e) { e.preventDefault(); var s = a.getAttribute('data-d'); if (nameOf(s)) { choose(s === now ? '' : s, true); } });
    });
  }
  var asked = new URLSearchParams(location.search).get('d');
  draw(false); if (asked && pick) choose(asked, false);
  var wait, last = innerWidth;
  addEventListener('resize', function () { if (innerWidth === last) return; last = innerWidth; clearTimeout(wait); wait = setTimeout(function () { draw(false); }, 120); });
  addEventListener('scroll', hideTip, { passive: true });
})();
