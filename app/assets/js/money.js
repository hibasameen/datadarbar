/* Pakistan Data Atlas — Monetary & External
   Charts SBP monetary and external series. Payload: data/money_data.js (window.DD_MONEY).

   Conventions follow finance.js: full redraw on every change (no D3 update pattern),
   one global #tip tooltip, and sidebar topics with #hash deep links.

   Two things specific to this page:
   - every multi-series chart has a chips row (series selection), and its end labels go
     through placeLabels(), which pushes colliding labels apart and adds a leader line;
   - the external balance is a two-sided treemap (dollars in / dollars out) whose panel
     widths are proportional to the totals, so a deficit is visible as a wider right box. */

/* ---------------- helpers ---------------- */
const tip = d3.select('#tip');
const showTip = (h, e) => { tip.html(h).style('opacity', 1); moveTip(e); };
const moveTip = e => { const p = 12; let x = e.clientX + p, y = e.clientY + p,
  w = tip.node().offsetWidth, hh = tip.node().offsetHeight;
  if (x + w > innerWidth) x = e.clientX - w - p;
  if (y + hh > innerHeight) y = e.clientY - hh - p;
  tip.style('left', x + 'px').style('top', y + 'px'); };
const hideTip = () => tip.style('opacity', 0);

const MON = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
const dt = s => new Date(s + 'T00:00:00');
const mLbl = s => MON[+s.slice(5, 7) - 1] + '-' + s.slice(0, 4);
const num = (v, d = 1) => v == null ? '—' : v.toLocaleString(undefined,
  { minimumFractionDigits: d, maximumFractionDigits: d });
const pct = (v, d = 1) => v == null ? '—' : (v >= 0 ? '+' : '') + v.toFixed(d) + '%';
const bn = v => v == null ? '—' : Math.abs(v) >= 1000
  ? (v / 1000).toFixed(1) + ' tn' : Math.round(v).toLocaleString() + ' bn';
const usdm = v => v == null ? '—' : (Math.abs(v) >= 1000 ? '$' + (v / 1000).toFixed(1) + 'bn' : '$' + Math.round(v) + 'm');
const fyOf = d => { const y = +d.slice(0, 4), m = +d.slice(5, 7); const f = m >= 7 ? y : y - 1;
  return `${f}-${String(f + 1).slice(2)}`; };

/* ---------------- series catalogue for the page ----------------
   key -> [label, colour]. Chart definitions below pick from these. */
const SER = {
  usd:['PKR per US$','var(--negative)'], reer:['Real (REER)','var(--green-800)'], neer:['Nominal (NEER)','var(--muted-2)'],
  cpi_nat:['National CPI','var(--green-900)'], cpi_urb:['Urban CPI','var(--green-800)'], cpi_rur:['Rural CPI','var(--gold-600)'],
  spi:['SPI (sensitive prices)','var(--teal-700)'], wpi:['WPI (wholesale)','var(--muted-2)'],
  cpi_urbf:['Urban food','var(--green-800)'], cpi_rurf:['Rural food','var(--green-600)'],
  cpi_urbnf:['Urban non-food','var(--green-300)'], cpi_rurnf:['Rural non-food','var(--green-400)'],
  cpi_urbc:['Urban core','var(--green-900)'], cpi_rurc:['Rural core','var(--green-800)'],
  pol_target:['Policy rate','var(--negative)'], pol_rev:['Reverse repo (ceiling)','var(--body)'], pol_repo:['Repo (floor)','var(--muted-2)'],
  /* tenors run light->dark with maturity, but nothing lighter than mid-grey: the
     first cut used #d3d1c7 for 1 week and its label vanished against white */
  kib_1w:['1 week','var(--muted-2)'], kib_2w:['2 weeks','var(--muted)'], kib_1m:['1 month','var(--body)'],
  kib_3m:['3 months','var(--green-300)'], kib_6m:['6 months','var(--green-800)'], kib_9m:['9 months','var(--green-900)'],
  kib_1y:['1 year','var(--gold-600)'], kib_2y:['2 years','var(--negative)'], kib_3y:['3 years','var(--negative)'],
  lend:['Lending','var(--negative)'], depo:['Deposits','var(--green-800)'],
  res_sbp:['SBP','var(--green-700)'], res_banks:['Banks','var(--muted-2)'], res_gold:['Gold','var(--gold-500)'], res_imf:['IMF position','var(--teal-700)'],
  gx:['Goods exports','var(--green-600)'], gm:['Goods imports','var(--negative)'], sx:['Services exports','var(--green-400)'],
  sm:['Services imports','var(--negative-100)'], ca:['Current account','var(--green-800)'], remit_bop:['Remittances','var(--teal-700)'],
  m1:['M1','var(--gold-600)'], m2:['M2','var(--green-700)'], m3:['M3','var(--green-800)'], notes:['Notes in circulation','var(--muted-2)'],
  npl_ratio:['NPL ratio','var(--negative)'],
  bl_gov:['Banks to government','var(--gold-600)'], bl_priv:['Banks to private sector','var(--green-800)'],
  bl_sbp:['State Bank to government','var(--muted-2)'],
  /* the long run (data/history_data.js) */
  gdp_growth:['Real GDP growth','var(--green-800)'],
  m2_growth:['Broad money (M2)','var(--green-700)'], m0_growth:['Reserve money (M0)','var(--gold-600)'],
  cpi_infl:['CPI inflation','var(--negative)'],
  imf_rev:['Revenue, IMF','var(--green-700)'], imf_exp:['Spending, IMF','var(--negative)'],
  imf_pb:['Primary balance, IMF','var(--teal-700)'], imf_ie:['Interest paid, IMF','var(--gold-600)'],
  sbp_rev:['Revenue, SBP','var(--green-300)'], sbp_exp:['Spending, SBP','var(--sienna-300)'],
  sbp_fb:['Fiscal balance, SBP','var(--teal-300)'],
  imf_debt:['Public debt','var(--body)'],
  /* land and resources (data/resources_data.js) */
  min_coal:['Coal','var(--body)'], min_natural_gas:['Natural gas','var(--teal-700)'],
  min_crude_oil:['Crude oil','var(--negative)'], min_limestone:['Limestone','var(--muted-2)'],
  min_rock_salt:['Rock salt','var(--gold-600)'], min_gypsum_anhydrite:['Gypsum','var(--sienna)'],
  min_chromite:['Chromite','var(--plum)'], min_baryte:['Baryte','var(--olive)'],
  cp_wheat:['Wheat, Lahore','var(--gold-600)'], cp_basmati:['Basmati, Multan','var(--green-800)'],
  cp_irri6:['Irri-6, Sukkur','var(--green-400)'], cp_maize:['Maize, Lahore','var(--sienna)'],
  em_agriculture:['Agriculture','var(--green-800)'], em_power:['Power','var(--negative)'],
  em_industry:['Industry (energy)','var(--slate)'], em_transport:['Road transport','var(--gold-600)'],
  em_waste:['Waste','var(--sienna)'], em_ippu:['Industrial processes','var(--plum)'],
  em_fugitives:['Fugitive (oil and gas)','var(--teal-700)'], em_residential:['Homes and businesses','var(--olive)'],
  em_aviation:['Aviation','var(--muted-2)'], em_railways:['Railways','var(--muted)']
};
/* Pakistan's comparators: each a chip on the peers chart. Pakistan is drawn
   heavier and in the house green; aggregates are dashed. */
const PEER_COL = { PAK:'var(--green-800)', IND:'var(--sienna)', BGD:'var(--teal-700)', LKA:'var(--plum)',
  NPL:'var(--slate)', AFG:'var(--muted)', IRN:'var(--olive)', EGY:'var(--gold-600)', IDN:'var(--rust)',
  NGA:'var(--grey-blue)', TUR:'var(--mauve)', SAS:'var(--body)', XN:'var(--muted-2)', WLD:'var(--line-strong)' };
const PEER_AGG = { SAS:1, XN:1, WLD:1 };
const lbl = k => SER[k] ? SER[k][0] : k, col = k => SER[k] ? SER[k][1] : 'var(--muted)';

/* chart -> {avail: keys offered as chips, def: default selection} */
const CH = {
  reer:   { avail:['reer','neer'], def:['reer','neer'] },
  cpi:    { avail:['cpi_nat','cpi_urb','cpi_rur','spi','wpi'], def:['cpi_nat','cpi_urb','cpi_rur'] },
  food:   { avail:['cpi_urbf','cpi_rurf','cpi_urbnf','cpi_rurnf','cpi_urbc','cpi_rurc'], def:['cpi_urbf','cpi_rurf'] },
  policy: { avail:['pol_target','pol_rev','pol_repo'], def:['pol_target','pol_rev','pol_repo'] },
  kibor:  { avail:['kib_1w','kib_2w','kib_1m','kib_3m','kib_6m','kib_9m','kib_1y','kib_2y','kib_3y'],
            def:['kib_1w','kib_3m','kib_6m','kib_1y','kib_3y'] },
  spread: { avail:['lend','depo'], def:['lend','depo'] },
  res:    { avail:['res_sbp','res_banks','res_gold','res_imf'], def:['res_sbp','res_banks'] },
  bop:    { avail:['gx','gm','sx','sm','remit_bop','ca'], def:['gx','gm','sx','sm','ca'] },
  money:  { avail:['m1','m2','m3','notes'], def:['m1','m2','m3'] },
  banklend: { avail:['bl_gov','bl_priv','bl_sbp'], def:['bl_gov','bl_priv','bl_sbp'] },
  gdplong: { avail:['gdp_growth'], def:['gdp_growth'] },
  moneylong: { avail:['m2_growth','m0_growth','cpi_infl'], def:['m2_growth','cpi_infl'] },
  debt:   { avail:['imf_debt'], def:['imf_debt'] },
  fiscal: { avail:['imf_rev','imf_exp','imf_pb','imf_ie','sbp_rev','sbp_exp','sbp_fb'],
            def:['imf_rev','imf_exp','imf_pb'] },
  peers:  { avail:['PAK','IND','BGD','LKA','NPL','AFG','IRN','EGY','IDN','NGA','TUR','SAS','XN','WLD'],
            def:['PAK','IND','BGD','LKA','SAS'] },
  mining: { avail:['min_coal','min_natural_gas','min_crude_oil','min_limestone','min_rock_salt',
                   'min_gypsum_anhydrite','min_chromite','min_baryte'],
            def:['min_coal','min_natural_gas','min_crude_oil','min_limestone'] },
  cropprice: { avail:['cp_wheat','cp_basmati','cp_irri6','cp_maize'],
               def:['cp_wheat','cp_basmati','cp_irri6','cp_maize'] },
  emissions: { avail:['em_agriculture','em_power','em_industry','em_transport','em_waste','em_ippu',
                      'em_fugitives','em_residential','em_aviation','em_railways'],
               def:['em_agriculture','em_power','em_industry','em_transport','em_waste'] }
};
const SEL = {}; Object.keys(CH).forEach(c => SEL[c] = new Set(CH[c].def));
const isDefault = c => { const d = CH[c].def; return SEL[c].size === d.length && d.every(k => SEL[c].has(k)); };

let D, S, M, H, scale = 'log', fy = null, fys = [], bopView = 'tree';
let gdpView = 'level', peerInd = 'NY.GDP.PCAP.PP.KD';
/* Nominal or real rupees for the money supply. The nominal series are kept
   and the real ones derived from them on demand with the site's GDP
   deflator (assets/js/deflate.js), interpolated to each month-end so the
   line does not step every July. */
let moneyPrice = 'nom', cropPrice = 'nom';
const NOM = {};
/* The same for crop prices, which are rupees per 40 kg by month. */
function setCropPrice(v) {
  cropPrice = v === 'real' && window.DDDeflate && DDDeflate.available ? 'real' : 'nom';
  CH.cropprice.avail.forEach(k => {
    if (!S[k]) return;
    if (!NOM[k]) NOM[k] = S[k];
    S[k] = cropPrice === 'real'
      ? NOM[k].map(([d, v]) => { const f = DDDeflate.factorDate(d); return [d, v == null || f == null ? null : v * f]; })
      : NOM[k];
  });
  d3.selectAll('#cpPrice button').classed('on', function () { return this.dataset.cp === cropPrice; });
  drawCropPrices();
}
function setMoneyPrice(v) {
  moneyPrice = v === 'real' && window.DDDeflate && DDDeflate.available ? 'real' : 'nom';
  CH.money.avail.forEach(k => {
    if (!NOM[k]) NOM[k] = S[k];
    S[k] = moneyPrice === 'real'
      ? NOM[k].map(([d, v]) => { const f = DDDeflate.factorDate(d); return [d, v == null || f == null ? null : v * f]; })
      : NOM[k];
  });
  d3.selectAll('#mPrice button').classed('on', function () { return this.dataset.mp === moneyPrice; });
  drawMoney(); writeHash(false);
}
let topic = 'rupee', applyingHash = false, _lastNavHash = '';

/* ---------------- topics ---------------- */
const TOPICS = [
 {k:'rupee', label:'The rupee',
  desc:'The exchange rate since 1947, and how the rupee has moved against its trading partners in real terms.',
  meta:'SBP bank floating average exchange rates (monthly, from Aug-1947) and the nominal/real effective exchange rate indices, base 2010 (from Jul-2001).'},
 {k:'prices', label:'Prices',
  desc:'Consumer price inflation, its components, and the gap between town and country.',
  meta:'PBS consumer price index (2015-16 base), sensitive price indicator and wholesale price index, distributed through SBP EasyData. Year-on-year, from Jul-2016.'},
 {k:'rates', label:'Interest rates',
  desc:'The policy rate, the interbank curve, and what banks pay and charge.',
  meta:'SBP structure of interest rates (policy rates from Jan-1956, KIBOR from Jun-2005) and weighted average lending and deposit rates (from Jan-2004).'},
 {k:'external', label:'External balance',
  desc:'Where the dollars come from and where they go; reserves; remittances.',
  meta:'SBP gold and FX reserves (from Jun-1948), the BPM6 monthly balance of payments summary (from Jul-2013), and country-wise workers’ remittances (from Jul-1972).'},
 {k:'money', label:'Money & banks',
  desc:'The money supply and the banking system’s bad loans.',
  meta:'SBP monetary aggregates M3 monthly profile (from Jun-2006) and segment-wise advances and non-performing loans (quarterly, to Jun-2025).'},
 {k:'longrun', label:'The long run',
  desc:'Seventy years: the size of the economy, money and prices, and the state’s finances since independence.',
  meta:'SBP Handbook of Statistics on Pakistan Economy 2020 (real GDP and prices from FY50, money from 1950, the consolidated budget from FY76) and the IMF’s Public Finances in Modern History (from 1950).'},
 {k:'peers', label:'Pakistan and its peers',
  desc:'Pakistan beside its neighbours and comparable economies, on the World Bank’s figures.',
  meta:'World Bank, World Development Indicators (CC BY 4.0), 1960 onwards.'},
 {k:'resources', label:'Land and resources',
  desc:'What comes out of the ground, what crops fetch at market, and where the greenhouse gases come from.',
  meta:'PBS mineral extraction via the Economic Survey statistical supplement (from FY1960-61); MNFSR Agricultural Statistics of Pakistan 2024-25 wholesale prices (from July 2006); PakEmis research inventory (FY2015-16 to FY2024-25). Compiled by Adaad.'}];

const TOPIC_DRAWS = {
  rupee:    () => { drawUsd(); drawReer(); },
  prices:   () => { drawCpi(); drawFood(); eachCityCard(c => c.draw()); },
  rates:    () => { drawPolicy(); drawKibor(); drawSpread(); },
  external: () => { drawRes(); drawBop(); drawRemit(); drawEmig(); },
  money:    () => { drawMoney(); drawNpl(); drawBankLend(); drawAgriCredit(); },
  longrun:  () => { drawGdpLong(); drawMoneyLong(); drawFiscal(); drawDebt(); },
  peers:    () => { drawPeers(); },
  resources: () => { drawMining(); drawCropPrices(); drawEmissions(); }
};
const TOPIC_GROUPS = [
 {label:'Prices & the rupee', keys:['rupee','prices']},
 {label:'Rates & money', keys:['rates','money']},
 {label:'The outside world', keys:['external']},
 {label:'The long view', keys:['longrun','peers']},
 {label:'Land and resources', keys:['resources']}];
/* An ES module since Economy became one page. Nothing here was renamed:
   module scope keeps this file's TOPICS, start, writeHash, toCSV and the
   rest to itself, including the ones that genuinely differ from finance.js
   and trade.js - toCSV takes rows of arrays here and rows of objects there.
   MINE is what this module answers for; when the hash names another
   module's topic it hides its own cards, panels and KPI strip. */
const MINE = TOPICS.map(t => t.k);
const MY_PANELS = ['sideScale', 'sideFy', 'kpis', 'pageFoot'];
function standDown() {
  /* Forget the last hash we wrote - see finance.js. Leaving these topics and
     returning to the same one matched _lastNavHash, so this module returned
     early and its cards stayed hidden. */
  _lastNavHash = '';
  MY_PANELS.forEach(id => { const el = document.getElementById(id);
    if (el) el.style.display = 'none'; });
  d3.selectAll('[data-topic]')
    .filter(function () { return MINE.indexOf(this.dataset.topic) >= 0; })
    .classed('topic-hidden', true);
}

/* ---------------- chart scaffolding ---------------- */
function frame(sel, hFrac, m, fallbackH) {
  const el = d3.select(sel); el.selectAll('*').remove();
  const W = el.node() ? (el.node().clientWidth || 1100) : 1100;
  /* phones: the right-hand gutter for end labels would eat a third of the plot,
     so it shrinks to fit a short value label and long names are dropped (the
     chips row above each chart is the legend). Charts with a right axis keep
     room for it. */
  const narrow = W < 600;
  if (narrow) m = Object.assign({}, m, { r: m.axisR ? 92 : 48, l: Math.min(m.l, 44) });
  const H = fallbackH || Math.max(narrow ? 240 : 260, Math.min(360, W * hFrac));
  const svg = el.append('svg').attr('width', W).attr('height', H).style('display', 'block');
  return { el, W, H, m, svg, labels: [], narrow };
}
const xTime = (f, dom) => d3.scaleTime().domain(dom).range([f.m.l, f.W - f.m.r]);
function axes(f, x, y, yFmt, xTicks) {
  f.svg.append('g').attr('transform', `translate(0,${f.H - f.m.b})`).attr('class', 'axis')
    .call(d3.axisBottom(x).ticks(xTicks || Math.floor((f.W - f.m.r) / 90)));
  f.svg.append('g').attr('transform', `translate(${f.m.l},0)`).attr('class', 'axis')
    .call(d3.axisLeft(y).ticks(6).tickFormat(yFmt || null))
    .call(g => g.selectAll('.tick line').clone().attr('x2', f.W - f.m.r - f.m.l).attr('class', 'gl'));
}
const zeroLine = (f, x, y) => f.svg.append('line').attr('x1', f.m.l).attr('x2', f.W - f.m.r)
  .attr('y1', y(0)).attr('y2', y(0)).attr('stroke', 'var(--line-strong)');
const linePath = (f, pts, x, y, colour, w, dash) => f.svg.append('path').datum(pts)
  .attr('fill', 'none').attr('stroke', colour).attr('stroke-width', w || 2)
  .attr('stroke-dasharray', dash || null)
  .attr('d', d3.line().defined(p => p[1] != null).x(p => x(dt(p[0]))).y(p => y(p[1])));

/* Queue an end-of-line label; placeLabels() lays them all out at the end. */
function endLabel(f, x, y, p, colour, text) {
  if (f.narrow && String(text).length > 6 && /[a-z]{3}/i.test(text)) return;   // no room on a phone; the chips are the legend
  if (!p) return;
  f.labels.push({ x: x(dt(p[0])), y: y(p[1]), colour, text });
}
/* Lay out the end-of-line labels so none overlap.

   One-dimensional dodge: sort by y, sweep forward pushing each label at least GAP
   below the previous one, then re-centre the whole stack on where the line ends
   actually are. Without the re-centring every label in a cluster gets pushed
   downward and the leaders fan out below the lines like a plunge in the data —
   which is exactly how the first version read. Leaders are faint elbows so they
   register as annotation, not as series. */
function placeLabels(f) {
  const L = f.labels; if (!L.length) return;
  const GAP = 13, top = f.m.t + 6, bot = f.H - f.m.b - 4;
  L.sort((a, b) => a.y - b.y);
  L.forEach(l => l.ty = l.y);
  for (let i = 1; i < L.length; i++) if (L[i].ty - L[i - 1].ty < GAP) L[i].ty = L[i - 1].ty + GAP;
  const shift = d3.mean(L, l => l.ty) - d3.mean(L, l => l.y);         // re-centre on the cluster
  L.forEach(l => l.ty -= shift);
  const over = L[L.length - 1].ty - bot, under = top - L[0].ty;         // then respect the plot edges
  if (over > 0) L.forEach(l => l.ty -= over);
  if (under > 0) L.forEach(l => l.ty += under);
  L.forEach(l => {
    const lx = l.x + 3, tx = l.x + 9;
    if (Math.abs(l.ty - l.y) > 2.5)
      f.svg.append('path').attr('fill', 'none').attr('stroke', l.colour).attr('stroke-width', .9).attr('opacity', .45)
        .attr('d', `M${lx},${l.y} H${lx + 3} V${l.ty} H${tx - 2}`);
    f.svg.append('text').attr('x', tx).attr('y', l.ty + 4).attr('font-size', 11)
      .attr('font-weight', 700).attr('fill', l.colour).text(l.text);
  });
}
/* Transparent overlay reporting the nearest date on mousemove. */
function hoverLayer(f, x, dates, render) {
  f.svg.append('rect').attr('x', f.m.l).attr('y', f.m.t)
    .attr('width', Math.max(0, f.W - f.m.r - f.m.l)).attr('height', Math.max(0, f.H - f.m.b - f.m.t))
    .attr('fill', 'transparent')
    .on('mousemove', function (e) {
      const mx = x.invert(d3.pointer(e, this)[0]);
      let best = null, bd = Infinity;
      dates.forEach(d => { const gap = Math.abs(dt(d) - mx); if (gap < bd) { bd = gap; best = d; } });
      if (best) showTip(render(best), e);
    })
    .on('mouseleave', hideTip);
}
const nodata = (sel, msg) => { const el = d3.select(sel); el.selectAll('*').remove();
  el.append('div').attr('class', 'nodata').text(msg); };
const at = (k, d) => { const p = (S[k] || []).find(q => q[0] === d); return p ? p[1] : null; };
const fmtPct = v => v == null ? '—' : v.toFixed(2) + '%';

/* ---------------- chips (series selection) ---------------- */
function chips(chart, onChange) {
  const box = d3.select('#chips-' + chart); if (box.empty()) return;
  box.selectAll('*').remove();
  CH[chart].avail.forEach(k => {
    const on = SEL[chart].has(k);
    box.append('button').attr('class', 'chip' + (on ? ' on' : '')).attr('data-k', k)
      .style('background', on ? col(k) : null).style('border-color', on ? col(k) : null)
      .html(`<span style="display:inline-block;width:8px;height:8px;border-radius:2px;background:${on ? 'var(--surface)' : col(k)};margin-right:6px;vertical-align:middle"></span>${lbl(k)}`)
      .on('click', () => {
        if (on && SEL[chart].size === 1) return;          // never empty a chart
        if (on) SEL[chart].delete(k); else SEL[chart].add(k);
        onChange(); writeHash(false);
      });
  });
}
/* Generic multi-line time chart used by most panels. */
/* SIX END DATES UNDER ONE BADGE. The payload is stamped 2026-08-28 and its
   49 series end on six different dates, from 2026-08-31 back to 2020-02-04.
   A single "latest" date would have been wrong for 43 of them.

   KIBOR 2 years and 3 years are the sharp case: SBP stopped publishing those
   tenors in February 2020, and 3 years is in this chart's DEFAULT selection,
   so the page opened on a line six years dead drawn beside live ones with
   nothing to say so.

   Frequency decides what a last date means. An As-Needed series like the
   policy rate has not gone stale when it has not moved - its last
   observation is the last DECISION - so it is reported that way and never
   flagged. Everything else is measured against the newest series on the same
   chart, and anything more than a year behind it is named. */
const STALE_DAYS = 400;
function freshLine(chart, keys) {
  const M = D.meta || {};
  const rows = keys.map(k => {
    const pts = S[k];
    if (!pts || !pts.length) return null;
    return { k: k, end: pts[pts.length - 1][0],
             asNeeded: /as.?needed/i.test((M[k] || {}).freq || '') };
  }).filter(Boolean);
  if (!rows.length) return;
  const dated = rows.filter(r => !r.asNeeded);
  const newest = dated.length
    ? dated.reduce((a, b) => (b.end > a.end ? b : a)).end : null;
  const stale = newest ? dated.filter(r =>
    (dt(newest) - dt(r.end)) / 86400000 > STALE_DAYS) : [];
  let html = '';
  if (newest) html += 'Observations to <b>' + newest + '</b>.';
  const asn = rows.filter(r => r.asNeeded);
  if (asn.length) html += (html ? ' ' : '')
    + 'Set as needed, so the last date is the last change: '
    + asn.map(r => lbl(r.k) + ' ' + r.end).join(', ') + '.';
  if (stale.length) html += ' <span class="fresh-stale"><b>Ended: </b>'
    + stale.map(r => lbl(r.k) + ' after ' + r.end).join(', ')
    + ' \u2014 no longer published, not a flat line.</span>';
  /* Every chart key is its card's suffix except this one, and relying on the
     coincidence meant the money-supply chart silently got no freshness line
     at all. Named, so the next mismatch fails visibly instead. */
  const CARD_OF = { money: 'sec-m' };
  const card = document.querySelector('#' + (CARD_OF[chart] || 'sec-' + chart));
  if (!card) { console.warn('freshLine: no card for chart', chart); return; }
  let el = card.querySelector('.freshness');
  if (!el) {
    el = document.createElement('div');
    el.className = 'freshness';
    const src = card.querySelector(':scope > .src');
    card.insertBefore(el, src || null);
  }
  el.innerHTML = html;
}
function multiLine(chart, sel, opts) {
  const keys = CH[chart].avail.filter(k => SEL[chart].has(k) && S[k] && S[k].length);
  if (!keys.length) return nodata(sel, 'Pick at least one series.');
  /* The long-run series are annual and dated mid-year only to sit on a time
     axis; "observations to 30 June" would read that placeholder as a date. */
  if (!opts.annual) freshLine(chart, keys);
  const f = frame(sel, opts.hFrac || 0.27, opts.m || { t: 16, r: 110, b: 28, l: 46 });
  const all = keys.flatMap(k => S[k]);
  const x = xTime(f, d3.extent(all, p => dt(p[0])));
  const lo = opts.zero === false ? d3.min(all, p => p[1]) * 0.94 : Math.min(0, d3.min(all, p => p[1]));
  const y = d3.scaleLinear().domain([lo, d3.max(all, p => p[1]) * 1.08]).nice().range([f.H - f.m.b, f.m.t]);
  // annual series get a tick a decade (two on a phone), not d3's guess
  axes(f, x, y, opts.yFmt, opts.annual ? d3.timeYear.every(f.narrow ? 20 : 10) : undefined);
  if (opts.refLine != null) {
    f.svg.append('line').attr('x1', f.m.l).attr('x2', f.W - f.m.r).attr('y1', y(opts.refLine)).attr('y2', y(opts.refLine))
      .attr('stroke', 'var(--line-strong)').attr('stroke-dasharray', '3 3');
    if (opts.refText) f.svg.append('text').attr('x', f.m.l + 4).attr('y', y(opts.refLine) - 5)
      .attr('font-size', 10).attr('fill', 'var(--muted-2)').text(opts.refText);
  } else if (lo < 0) zeroLine(f, x, y);
  if (opts.before) opts.before(f, x, y, keys);
  keys.forEach(k => {
    linePath(f, S[k], x, y, col(k), opts.emph && opts.emph === k ? 2.6 : 1.8,
             opts.dash ? opts.dash(k) : null);
    endLabel(f, x, y, S[k][S[k].length - 1], col(k), lbl(k));
  });
  placeLabels(f);
  const dates = [...new Set(all.map(p => p[0]))].sort();
  hoverLayer(f, x, dates, d => `<b>${(opts.dLbl || mLbl)(d)}</b><br>` +
    keys.map(k => `${lbl(k)} ${opts.fmt ? opts.fmt(at(k, d)) : num(at(k, d), 2)}`).join('<br>'));
  return f;
}

/* ---------------- charts: the rupee ---------------- */
function drawUsd() {
  const pts = S.usd; if (!pts) return nodata('#chUsd', 'No exchange-rate data.');
  const f = frame('#chUsd', 0.30, { t: 16, r: 92, b: 28, l: 52 });
  const x = xTime(f, d3.extent(pts, p => dt(p[0])));
  const vals = pts.map(p => p[1]);
  const y = (scale === 'log'
      ? d3.scaleLog().domain([d3.min(vals) * 0.9, d3.max(vals) * 1.15])
      : d3.scaleLinear().domain([0, d3.max(vals) * 1.08]).nice())
    .range([f.H - f.m.b, f.m.t]);
  axes(f, x, y, d => scale === 'log' ? (d >= 1 ? d3.format('~s')(d) : d) : d3.format('~s')(d));
  linePath(f, pts, x, y, col('usd'), 2);
  const last = pts[pts.length - 1];
  endLabel(f, x, y, last, col('usd'), 'Rs ' + num(last[1], 0)); placeLabels(f);
  hoverLayer(f, x, pts.map(p => p[0]), d => `<b>${mLbl(d)}</b><br>Rs ${num(at('usd', d), 2)} per US$`);
}
function drawReer() {
  chips('reer', drawReer);
  multiLine('reer', '#chReer', { zero: false, refLine: 100, refText: '2010 = 100', fmt: v => num(v, 1),
    m: { t: 16, r: 120, b: 28, l: 44 } });
}

/* ---------------- charts: prices ---------------- */
function drawCpi() {
  chips('cpi', drawCpi);
  multiLine('cpi', '#chCpi', { yFmt: d => d + '%', fmt: fmtPct, emph: 'cpi_nat', m: { t: 16, r: 140, b: 28, l: 44 } });
}
function drawFood() {
  chips('food', drawFood);
  multiLine('food', '#chFood', { yFmt: d => d + '%', fmt: fmtPct, m: { t: 16, r: 120, b: 28, l: 44 },
    /* shade the urban-rural food gap when both are shown; green = rural worse */
    before: (f, x, y, keys) => {
      if (!(keys.includes('cpi_urbf') && keys.includes('cpi_rurf'))) return;
      const u = {}; S.cpi_urbf.forEach(p => u[p[0]] = p[1]);
      const pair = S.cpi_rurf.filter(p => u[p[0]] != null).map(p => ({ d: p[0], u: u[p[0]], r: p[1] }));
      f.svg.append('path').datum(pair).attr('fill', col('cpi_rurf')).attr('opacity', .14)
        .attr('d', d3.area().x(p => x(dt(p.d))).y0(p => y(p.u)).y1(p => y(p.r)));
    } });
}

/* ---------------- charts: prices and wages by city ----------------
   Three cards share this: PBS's prices of 51 essentials, its cement and fertiliser
   prices, and its daily wage rates, each in 17 cities. Payloads are fetched when a
   card is first on screen, by a script tag so the page still works from a file. The
   ?v= is copied from this module's own tag: apply_shell.py hashes data/ into it.

   Not multiLine charts, because the series change with the item. The national
   average is always drawn. A city takes the first free colour when it is picked
   and keeps it until it is dropped, so removing one never repaints the others;
   six is what the palette can tell apart beside the national line. */
const CITY_MAX = 6, CITY_COL = DDPalette.categorical.slice(1, 1 + CITY_MAX), CITY_NAT = 'var(--green-900)';
const CITIES = ['Bahawalpur', 'Bannu', 'Faisalabad', 'Gujranwala', 'Hyderabad', 'Islamabad', 'Karachi', 'Khuzdar',
  'Lahore', 'Larkana', 'Multan', 'Peshawar', 'Quetta', 'Rawalpindi', 'Sargodha', 'Sialkot', 'Sukkur'];
const cityCode = c => c.toLowerCase();
const rs = v => v == null ? 'not published' : 'Rs ' + num(v, v < 100 ? 2 : 0);
const lastShown = pts => { for (let i = pts.length - 1; i >= 0; i--) if (pts[i][1] != null) return pts[i]; return null; };

const cityFiles = {};
function loadCityFile(file, done, failed) {
  const own = document.querySelector('script[src*="assets/js/money.js"]');
  const v = own && (own.getAttribute('src').match(/\?v=\w+/) || [''])[0];
  if (!cityFiles[file]) cityFiles[file] = new Promise((yes, no) => {
    const s = document.createElement('script');
    s.src = file + (v || ''); s.onload = yes;
    s.onerror = () => { s.remove(); delete cityFiles[file]; no(); };
    document.head.appendChild(s);
  });
  cityFiles[file].then(done, failed);
}

/* o: name (sec-, ch and chips- ids and the CSV button follow from it), file, data(),
   first (item id), cities (the default four), key (one letter that prefixes its share-link
   keys), csv (file name stem), bridge (dot across a missing month). */
function cityCard(o) {
  const sec = '#sec-' + o.name, chart = '#ch' + o.name[0].toUpperCase() + o.name.slice(1), q = c => `${sec} .${c}`;
  let P = null, loading = false, item = o.first, view = 'time', real = false, pick = o.cities.slice();
  const same = (a, b) => a.filter(Boolean).slice().sort().join() === b.slice().sort().join();
  const isDefault = () => same(pick, o.cities);
  const canReal = () => !!window.DDDeflate && DDDeflate.available;
  const current = () => P.items.find(i => i.id === item) || P.items[0];
  /* Prices for one line, in the rupees chosen. A month's deflator is read at mid-month. */
  const vals = a => a.map((v, i) => [P.months[i] + '-01', v == null ? null
    : real ? v * DDDeflate.factorDate(P.months[i] + '-15') : v]);

  function load() {
    if (loading) return;
    loading = true;
    loadCityFile(o.file, () => { P = o.data() || null; if (P) { buildItems(); draw(); } },
      () => { loading = false;
        nodata(chart, 'The figures did not load. Check your connection and open this chart again.'); });
  }
  function buildItems() {
    const sel = d3.select(q('cc-item')); sel.selectAll('*').remove();
    const groups = d3.group(P.items, i => i.g), oneUnit = new Set(P.items.map(i => i.per)).size === 1;
    groups.forEach((list, g) => {
      (groups.size > 1 ? sel.append('optgroup').attr('label', g) : sel).selectAll(null).data(list).join('option')
        .attr('value', i => i.id).text(i => oneUnit ? i.n : `${i.n}, per ${i.per}`);
    });
  }
  function draw() {
    const card = document.querySelector(sec);
    if (!card || !card.offsetParent) return;               // another tab is open; the nav redraws on arrival
    if (!P) { if (!loading) nodata(chart, 'Loading…'); return load(); }
    const it = current();
    item = it.id;
    d3.select(q('cc-item')).property('value', it.id);
    d3.selectAll(q('cc-view') + ' button').classed('on', function () { return this.dataset.v === view; });
    d3.selectAll(q('cc-price') + ' button').classed('on', function () { return (this.dataset.v === 'real') === real; });
    d3.select(sec + ' h2 .unit').text(`— ${it.n.replace(/^[A-Z](?=[a-z])/, c => c.toLowerCase())}, `
      + (real ? DDDeflate.unit : 'rupees') + ` per ${it.per}`);
    drawChips(it);
    if (view === 'rank') rank(it); else lines(it);
  }
  function drawChips(it) {
    const box = d3.select('#chips-' + o.name); box.selectAll('*').remove();
    box.style('display', view === 'rank' ? 'none' : null);
    const full = pick.filter(Boolean).length >= CITY_MAX;
    P.cities.forEach((c, k) => {
      const slot = pick.indexOf(c), on = slot >= 0, never = it.v[k].every(v => v == null);
      const colour = on && !never ? CITY_COL[slot] : null, off = !on && (full || never);
      box.append('button').attr('class', 'chip' + (on && !never ? ' on' : '')).attr('aria-pressed', on)
        .property('disabled', off).style('opacity', off || never ? .45 : null)
        .attr('title', never ? 'PBS publishes no price here for this item'
          : off ? `Drop a city first: ${CITY_MAX} at a time` : null)
        .style('background', colour).style('border-color', colour).text(c)
        .on('click', () => {
          if (on) pick[slot] = null;
          else { const free = pick.indexOf(null); if (free >= 0) pick[free] = c; else pick.push(c); }
          draw(); writeHash(false);
        });
    });
  }
  function lines(it) {
    const all = pick.map((c, i) => c && { n: c, col: CITY_COL[i], pts: vals(it.v[P.cities.indexOf(c)]) })
      .filter(l => l && lastShown(l.pts));
    all.push({ n: 'National average', col: CITY_NAT, pts: vals(it.nat), nat: true });
    const f = frame(chart, 0.30, { t: 16, r: 122, b: 28, l: 52 });
    const has = P.months.map((m, i) => i).filter(i => it.nat[i] != null || it.v.some(v => v[i] != null));
    const day = i => dt(P.months[i] + '-01'), shown = all.flatMap(l => l.pts).filter(p => p[1] != null);
    /* Years with no sheet at all are cut out of the axis and marked, or they would take
       most of the width. The months either side keep one scale. */
    const cut = has.findIndex((i, k) => k && i - has[k - 1] > 24);
    const y = d3.scaleLinear().domain([0, d3.max(shown, p => p[1]) * 1.08]).nice().range([f.H - f.m.b, f.m.t]);
    let x = xTime(f, [day(has[0]), day(has[has.length - 1])]);
    if (cut > 0) {
      const a = has[cut - 1], b = has[cut], L = f.m.l, R = f.W - f.m.r, GAP = 56;
      const w1 = (R - L - GAP) * (a - has[0]) / (a - has[0] + has[has.length - 1] - b);
      x = d3.scaleTime().domain([day(has[0]), day(a), day(b), day(has[has.length - 1])]).range([L, L + w1, L + w1 + GAP, R]);
      axes(f, x, y, d => d.toLocaleString());
      f.svg.select('.axis').selectAll('.tick').remove();   // a tick a year would pile up in the cut
      f.svg.append('rect').attr('x', L + w1 + 8).attr('y', f.m.t - 1).attr('width', GAP - 16).attr('height', f.H - f.m.b - f.m.t + 3)
        .attr('fill', 'var(--surface)');
      const lab = i => mLbl(P.months[i] + '-01'), g = f.svg.append('g').attr('font-size', 11).attr('fill', 'var(--muted)');
      const tick = (i, anchor) => g.append('text').attr('x', x(day(i))).attr('y', f.H - f.m.b + 17).attr('text-anchor', anchor).text(lab(i));
      tick(has[0], 'start'); if (w1 > 130) tick(a, 'end');
      if (R - L - GAP - w1 > 130) tick(b, 'start');
      tick(has[has.length - 1], 'end');
      const cx = L + w1 + GAP / 2, cy = (f.m.t + f.H - f.m.b) / 2;
      ['No figures', `${lab(a + 1)} to ${lab(b - 1)}`].forEach((t, k) => g.append('text')
        .attr('transform', `translate(${cx - 3 + k * 14},${cy}) rotate(-90)`).attr('text-anchor', 'middle').text(t));
    } else axes(f, x, y, d => d.toLocaleString(), has.length < 24 ? 5 : null);
    all.forEach(l => {
      linePath(f, l.pts, x, y, l.col, l.nat ? 2.8 : 1.8);
      /* a month or two with no sheet: join the ends with dots, so the line can be followed */
      if (o.bridge) l.pts.reduce((prev, p, i) => {
        if (p[1] == null) return prev;
        if (prev != null && i - prev > 1 && i - prev <= 3) linePath(f, [l.pts[prev], p], x, y, l.col, 1.4, '1.5 3.5');
        return i;
      }, null);
      /* a month between two blanks is a line of no length: mark it */
      l.pts.forEach((p, i) => { if (p[1] != null && !(l.pts[i - 1] || [])[1] && !(l.pts[i + 1] || [])[1])
        f.svg.append('circle').attr('cx', x(dt(p[0]))).attr('cy', y(p[1])).attr('r', 2).attr('fill', l.col); });
      endLabel(f, x, y, lastShown(l.pts), l.col, l.nat ? 'National' : l.n);
    });
    placeLabels(f);
    hoverLayer(f, x, has.map(i => P.months[i] + '-01'), d => {
      const i = P.months.indexOf(d.slice(0, 7));
      return `<b>${mLbl(d)}</b><br>` + all.slice().sort((a, b) => (b.pts[i][1] ?? -1) - (a.pts[i][1] ?? -1))
        .map(l => `${l.nat ? '<b>National</b>' : l.n} ${rs(l.pts[i][1])}`).join('<br>');
    });
  }
  /* All 17 cities in the latest month, dearest first, against PBS's national average. */
  function rank(it) {
    const i = P.months.length - 1, m = P.months[i] + '-01';
    const nat = vals(it.nat)[i][1];
    const rows = P.cities.map((c, k) => ({ c, v: vals(it.v[k])[i][1] }));
    const have = rows.filter(r => r.v != null).sort((a, b) => b.v - a.v), gone = rows.filter(r => r.v == null);
    if (!have.length) return nodata(chart, `PBS published no city prices for this item in ${mLbl(m)}.`);
    const ROW = 22, narrow = document.querySelector(chart).clientWidth < 600, end = 26 + ROW * have.length;
    /* the cities with no price can run past one line */
    const names = gone.map(r => r.c), per = narrow ? 4 : 12, note = [];
    for (let k = 0; k < names.length; k += per) note.push(names.slice(k, k + per).join(', ') + (k + per < names.length ? ',' : ''));
    if (note.length) note[0] = 'Not published: ' + note[0];
    const f = frame(chart, 0, { t: 26, r: 150, b: 8, l: 86 }, end + 8 + (note.length ? 6 + 15 * note.length : 0));
    const right = f.narrow ? 96 : 150, left = 86;           // frame() narrows gutters for line charts
    const x = d3.scaleLinear().domain([0, Math.max(nat || 0, have[0].v)]).range([left, f.W - right]);
    have.forEach((r, k) => {
      const y0 = 26 + k * ROW, d = nat ? 100 * (r.v / nat - 1) : null;
      const g = f.svg.append('g').on('mousemove', e => showTip(`<b>${r.c}</b>, ${mLbl(m)}<br>${rs(r.v)} per ${it.per}`
        + (d == null ? '' : `<br>${pct(d)} against the national average`), e)).on('mouseleave', hideTip);
      g.append('rect').attr('x', 0).attr('y', y0).attr('width', f.W).attr('height', ROW).attr('fill', 'transparent');
      g.append('text').attr('x', left - 8).attr('y', y0 + 15).attr('text-anchor', 'end').attr('font-size', 12)
        .attr('fill', 'var(--ink)').text(r.c);
      g.append('rect').attr('x', left).attr('y', y0 + 4).attr('width', Math.max(1, x(r.v) - left)).attr('height', ROW - 8)
        .attr('rx', 2).attr('fill', DDPalette.categorical[0]);
      g.append('text').attr('x', f.W - right + 8).attr('y', y0 + 15).attr('font-size', 12).attr('font-weight', 700)
        .attr('fill', 'var(--ink)').text(rs(r.v));
      if (!f.narrow && d != null) g.append('text').attr('x', f.W - 4).attr('y', y0 + 15).attr('text-anchor', 'end')
        .attr('font-size', 11).attr('fill', 'var(--muted)').text(pct(d));
    });
    if (nat) {
      f.svg.append('line').attr('x1', x(nat)).attr('x2', x(nat)).attr('y1', 20).attr('y2', end)
        .attr('stroke', CITY_COL[0]).attr('stroke-width', 2).attr('stroke-dasharray', '4 3').style('pointer-events', 'none');
      f.svg.append('text').attr('x', Math.max(x(nat), 175)).attr('y', 14).attr('text-anchor', 'end')
        .attr('font-size', 11).attr('font-weight', 700).attr('fill', CITY_NAT)
        .text(f.narrow ? `National, ${mLbl(m)}: ${rs(nat)}` : `${mLbl(m)}, national average ${rs(nat)}`);
    }
    note.forEach((t, k) => f.svg.append('text').attr('x', f.narrow ? 0 : left).attr('y', end + 17 + 15 * k)
      .attr('font-size', 11).attr('fill', 'var(--muted)').text(t));
  }
  function csv() {
    const it = current(), cols = [it.nat, ...it.v].map(vals);
    return [o.csv + '-' + it.n.toLowerCase().replace(/[^a-z]+/g, '-').replace(/-$/, '') + (real ? '-real' : ''),
      [['month', 'item', 'unit', 'national_average', ...P.cities.map(c => c.toLowerCase())],
       ...P.months.map((m, i) => [m, it.pbs, it.unit, ...cols.map(c => c[i][1] == null ? '' : +c[i][1].toFixed(2))])]];
  }
  function init() {
    const change = () => { draw(); writeHash(false); };
    d3.select(q('cc-item')).on('change', function () { item = this.value; change(); });
    d3.selectAll(q('cc-view') + ' button').on('click', function () { view = this.dataset.v; change(); });
    d3.selectAll(q('cc-price') + ' button').on('click', function () { real = canReal() && this.dataset.v === 'real'; change(); });
    if (canReal()) d3.select(q('cc-price') + ' button[data-v="real"]').text(DDDeflate.label);
    else d3.select(q('cc-price')).style('display', 'none');
  }
  /* <letter>i item, v view, r real, c cities; the c_-prefixed keys belong to the chips charts. */
  const K = s => o.key + s;
  function toHash(p) {
    if (item !== o.first) p.set(K('i'), item);
    if (view !== 'time') p.set(K('v'), view);
    if (real) p.set(K('r'), 'real');
    if (!isDefault()) p.set(K('c'), pick.filter(Boolean).map(cityCode).join('.') || 'none');
  }
  function fromHash(h) {
    item = /^[a-z0-9-]+$/.test(h[K('i')] || '') ? h[K('i')] : o.first;
    view = h[K('v')] === 'rank' ? 'rank' : 'time';
    real = h[K('r')] === 'real' && canReal();
    const c = h[K('c')], want = c == null ? null
      : [...new Set(c.split('.'))].map(k => CITIES.find(a => cityCode(a) === k)).filter(Boolean);
    if (!want) { if (!isDefault()) pick = o.cities.slice(); }
    else if (!same(pick, want)) pick = want.slice(0, CITY_MAX);
  }
  return { draw, csv, init, toHash, fromHash, ready: () => !!P };
}
const CITY_CARDS = {
  cityprices: cityCard({ name: 'cityprices', file: 'data/city_prices.js', data: () => window.DD_CITY_PRICES, first: '01',
    cities: ['Karachi', 'Lahore', 'Peshawar', 'Quetta'], key: 'c', csv: 'city-prices' }),
  /* fertiliser is not priced in Karachi */
  materials: cityCard({ name: 'materials', file: 'data/wages_materials.js', data: () => (window.DD_WAGES_MATERIALS || {}).materials,
    first: 'cement', cities: ['Hyderabad', 'Lahore', 'Peshawar', 'Quetta'], key: 'f', csv: 'city-prices', bridge: true }),
  wages: cityCard({ name: 'wages', file: 'data/wages_materials.js', data: () => (window.DD_WAGES_MATERIALS || {}).wages,
    first: 'unskilled', cities: ['Karachi', 'Lahore', 'Peshawar', 'Quetta'], key: 'w', csv: 'city-wages', bridge: true })
};
const eachCityCard = fn => Object.values(CITY_CARDS).forEach(fn);

/* ---------------- charts: rates ---------------- */
function drawPolicy() {
  chips('policy', drawPolicy);
  const keys = CH.policy.avail.filter(k => SEL.policy.has(k) && S[k]);
  if (!keys.length) return nodata('#chPolicy', 'Pick at least one series.');
  /* Drawn by hand rather than through multiLine, so it needs the freshness
     line explicitly. These are As-Needed series and the helper reports them
     as a last change rather than a stale end, which is the whole reason the
     distinction exists. */
  freshLine('policy', keys);
  const f = frame('#chPolicy', 0.28, { t: 16, r: 150, b: 28, l: 44 });
  const all = keys.flatMap(k => S[k]);
  const x = xTime(f, d3.extent(all, p => dt(p[0])));
  const y = d3.scaleLinear().domain([0, d3.max(all, p => p[1]) * 1.08]).nice().range([f.H - f.m.b, f.m.t]);
  axes(f, x, y, d => d + '%');
  /* as-needed data: the rate holds until it is changed, so step, never interpolate */
  const step = d3.line().curve(d3.curveStepAfter).x(p => x(dt(p[0]))).y(p => y(p[1]));
  const today = all.reduce((a, p) => p[0] > a ? p[0] : a, '');
  keys.forEach(k => {
    const pts = S[k].concat([[today, S[k][S[k].length - 1][1]]]);   // hold the last rate to the latest date
    f.svg.append('path').datum(pts).attr('fill', 'none').attr('stroke', col(k))
      .attr('stroke-width', k === 'pol_target' ? 2.6 : 1.6).attr('d', step);
    endLabel(f, x, y, [today, S[k][S[k].length - 1][1]], col(k), lbl(k));
  });
  placeLabels(f);
  const held = (k, d) => { let v = null; for (const p of S[k] || []) { if (p[0] <= d) v = p[1]; else break; } return v; };
  hoverLayer(f, x, [...new Set(all.map(p => p[0]))].sort(), d => `<b>${mLbl(d)}</b><br>` +
    keys.map(k => `${lbl(k)} ${fmtPct(held(k, d))}`).join('<br>'));
}
function drawKibor() {
  chips('kibor', drawKibor);
  multiLine('kibor', '#chKibor', { yFmt: d => d + '%', fmt: fmtPct, m: { t: 16, r: 90, b: 28, l: 44 } });
}
function drawSpread() {
  chips('spread', drawSpread);
  multiLine('spread', '#chSpread', { yFmt: d => d + '%', fmt: fmtPct, m: { t: 16, r: 90, b: 28, l: 44 },
    before: (f, x, y, keys) => {
      if (!(keys.includes('lend') && keys.includes('depo'))) return;
      const l = {}; S.lend.forEach(p => l[p[0]] = p[1]);
      const pair = S.depo.filter(p => l[p[0]] != null).map(p => ({ d: p[0], l: l[p[0]], dp: p[1] }));
      f.svg.append('path').datum(pair).attr('fill', col('lend')).attr('opacity', .10)
        .attr('d', d3.area().x(p => x(dt(p.d))).y0(p => y(p.dp)).y1(p => y(p.l)));
    } });
}

/* ---------------- charts: external ---------------- */
function importCover() {
  /* months of goods imports the SBP's reserves would pay for, on a trailing
     12-month average of imports (a single month is far too noisy) */
  if (!S.res_sbp || !S.gm) return [];
  const imp = {}; S.gm.forEach(p => imp[p[0]] = p[1]);
  const dates = S.gm.map(p => p[0]).sort(), roll = {};
  dates.forEach((d, i) => {
    const win = dates.slice(Math.max(0, i - 11), i + 1).map(k => imp[k]).filter(v => v != null);
    if (win.length >= 6) roll[d] = win.reduce((a, b) => a + b, 0) / win.length;
  });
  return S.res_sbp.filter(p => roll[p[0]]).map(p => [p[0], p[1] / roll[p[0]]]);
}
const usdBn = d => '$' + (d / 1000) + 'bn';
function drawRes() {
  chips('res', drawRes);
  const cover = importCover();
  /* the import-cover line gets its own right-hand axis rather than borrowing the
     dollar one — a reader looking at "3 months" against a $-scale is being misled */
  multiLine('res', '#chRes', { yFmt: usdBn, fmt: v => usdm(v), hFrac: 0.30,
    m: { t: 16, r: 150, b: 28, l: 56, axisR: true },
    before: (f, x, y) => {
      if (!cover.length) return;
      const y2 = d3.scaleLinear().domain([0, Math.max(9, d3.max(cover, p => p[1]))]).nice().range([f.H - f.m.b, f.m.t]);
      const ax = f.svg.append('g').attr('transform', `translate(${f.W - f.m.r + 44},0)`).attr('class', 'axis')
        .call(d3.axisRight(y2).ticks(5).tickFormat(d => d + ' m'));
      ax.selectAll('text').attr('fill', 'var(--gold-600)');
      ax.select('.domain').attr('stroke', 'var(--gold-400)');
      f.svg.append('text').attr('x', f.W - f.m.r + 44).attr('y', f.m.t - 4).attr('font-size', 9.5)
        .attr('fill', 'var(--gold-600)').text(f.narrow ? 'months' : 'months of imports');
      f.svg.append('path').datum(cover).attr('fill', 'none').attr('stroke', 'var(--gold-500)')
        .attr('stroke-width', 1.6).attr('stroke-dasharray', '4 3')
        .attr('d', d3.line().x(p => x(dt(p[0]))).y(p => y2(p[1])));
      f.svg.append('line').attr('x1', x(dt(cover[0][0]))).attr('x2', f.W - f.m.r).attr('y1', y2(3)).attr('y2', y2(3))
        .attr('stroke', 'var(--gold-500)').attr('opacity', .5).attr('stroke-dasharray', '2 4');
      f.svg.append('text').attr('x', x(dt(cover[0][0])) + 4).attr('y', y2(3) - 4).attr('font-size', 9.5)
        .attr('fill', 'var(--gold-600)').text('3 months’ cover');
      endLabel(f, x, y2, cover[cover.length - 1], 'var(--gold-600)', cover[cover.length - 1][1].toFixed(1) + ' mths');
    } });
}

/* The balance of payments, two ways: a two-sided treemap of one fiscal year, or the
   monthly trend. Treemap panel widths are proportional to totals, so the deficit is
   literally the extra width of the right-hand box. */
const CREDITS = [['gx', 'Goods exports'], ['sx', 'Services exports'], ['remit_bop', 'Remittances'],
                 ['sic_other', 'Other transfers in'], ['pic', 'Income received']];
const DEBITS  = [['gm', 'Goods imports'], ['sm', 'Services imports'], ['pid', 'Income paid abroad'],
                 ['sid', 'Transfers out']];
const CRED_COL = { gx:'var(--green-700)', sx:'var(--green-800)', remit_bop:'var(--teal-700)', sic_other:'var(--green-300)', pic:'var(--green-400)' };
const DEB_COL  = { gm:'var(--negative)', sm:'var(--gold-600)', pid:'var(--negative)', sid:'var(--negative-100)' };
const fySum = (k, f) => (S[k] || []).filter(p => fyOf(p[0]) === f).reduce((a, p) => a + p[1], 0);
const bopMonths = f => (D.bop_months && D.bop_months[f]) || 0;

/* Drill-down, nested. D.drill.nodes[k] holds a tree under each top-level tile
   (goods to four levels, services by type, remittances by source, income paid by
   sector); node values are FY totals aligned to D.drill.fys. A box that has been
   opened is subdivided in place, inside its own area, so "dollars in / dollars out"
   and the deficit stay on screen while you drill. bopOpen is the set of open paths
   ('gx', 'gx.1', 'gm.2.0'); hash: bz=gx.1|gm.2.0 */
let bopOpen = new Set();
const TOP_NAME = Object.fromEntries([...CREDITS, ...DEBITS]);
const drillRoot = k => D.drill && D.drill.nodes && D.drill.nodes[k];
function drillNode(path) {
  let nd = drillRoot(path[0]);
  for (const i of path.slice(1)) nd = nd && nd.ch && nd.ch[i];
  return nd;
}
const fyIdx = () => D.drill ? D.drill.fys.indexOf(fy) : -1;
const nodeVal = (nd, i) => (nd.v && nd.v[i] != null) ? nd.v[i] : null;
const pathKey = p => p.join('.');
const isDark = c => d3.hsl(c).l < 0.62;

/* Build the hierarchy for one side. Children are only attached where the box is
   open. Each child's AREA is its share of the parent's displayed value (the parent
   keeps the headline figure, so the two panels still add up to the current account);
   its $ figure in the tooltip is the source value. For goods the two differ by the
   freight adjustment, and the tooltip says so. */
function sideTree(items, fi) {
  const build = (path, n, v, kids, colour, depth) => {
    const node = { path, n, v, colour, depth, has: !!(kids && kids.length) };
    if (node.has && bopOpen.has(pathKey(path))) {
      const raw = kids.map((c, i) => ({ i, c, val: nodeVal(c, fi) })).filter(d => d.val > 0);
      const sum = d3.sum(raw, d => d.val);
      if (raw.length && sum > 0) {
        raw.sort((a, b) => b.val - a.val);
        node.children = raw.map((d, r) => build([...path, d.i], d.c.n, d.val, d.c.ch,
          d3.interpolateRgb(colour, DDPalette.token('surface', '#ffffff'))(raw.length === 1 ? 0.15 : 0.15 + 0.5 * r / (raw.length - 1)), depth + 1));
        node.scale = v / sum;     // area factor applied to children
        node.children.forEach(c => c.area = c.v * node.scale);
        return node;
      }
    }
    node.area = v;
    return node;
  };
  return { children: items.map(d => build([d.k], d.n, d.v, (drillRoot(d.k) || {}).ch, DDPalette.resolve(d.colour), 1)) };
}

/* depth toggle: open every box down to level n (0 = none, 9 = everything) */
function openToDepth(n) {
  bopOpen = new Set();
  const walk = (path, kids, depth) => { if (!kids || !kids.length || depth > n) return;
    bopOpen.add(pathKey(path)); kids.forEach((c, i) => walk([...path, i], c.ch, depth + 1)); };
  [...CREDITS, ...DEBITS].forEach(([k]) => { const r = drillRoot(k); if (r) walk([k], r.ch, 1); });
  drawBop(); writeHash(true);
}
function syncDepthSeg() {
  /* highlight the level the open set corresponds to, if it corresponds to one */
  const depths = [0, 1, 2, 9].map(n => { const s = new Set();
    const walk = (path, kids, depth) => { if (!kids || !kids.length || depth > n) return; s.add(pathKey(path)); kids.forEach((c, i) => walk([...path, i], c.ch, depth + 1)); };
    [...CREDITS, ...DEBITS].forEach(([k]) => { const r = drillRoot(k); if (r) walk([k], r.ch, 1); });
    return [n, s]; });
  const cur = [...bopOpen].sort().join('|');
  const match = depths.find(([n, s]) => [...s].sort().join('|') === cur);
  d3.selectAll('#bopDepthSeg button').classed('on', function () { return match && +this.dataset.depth === match[0]; });
}
function toggleOpen(path) {
  const k = pathKey(path);
  if (bopOpen.has(k)) { [...bopOpen].forEach(o => { if (o === k || o.startsWith(k + '.')) bopOpen.delete(o); }); }
  else bopOpen.add(k);
  drawBop(); writeHash(true);
}

/* one side: a nested treemap of whatever is open */
function nestedPanel(svg, tree, x0, y0, w, h, title, total, subtitle, fi) {
  const root = d3.hierarchy(tree).sum(d => d.children ? 0 : (d.area || 0));
  d3.treemap().size([w, h]).paddingInner(3).paddingOuter(d => d.depth ? 3 : 0)
    .paddingTop(d => d.depth && d.children ? 20 : (d.depth ? 3 : 0)).round(true)(root);
  const g = svg.append('g').attr('transform', `translate(${x0},${y0})`);
  svg.append('text').attr('x', x0).attr('y', 16).attr('font-size', 13).attr('font-weight', 800)
    .attr('fill', 'var(--green-900)').text(title);
  svg.append('text').attr('x', x0).attr('y', 32).attr('font-size', 11.5).attr('font-weight', 600)
    .attr('fill', 'var(--muted)').text(subtitle);
  const nodes = root.descendants().filter(d => d.depth > 0);
  const cell = g.selectAll('g').data(nodes).join('g').attr('transform', d => `translate(${d.x0},${d.y0})`);
  const tipHtml = d => {
    const dd = d.data, parent = d.parent && d.parent.depth ? d.parent.data : null;
    let h = `<b>${dd.n}</b><br>${usdm(dd.v)} in ${fy}`;
    if (parent) h += `<br>${(100 * dd.v / d3.sum(d.parent.children, c => c.data.v)).toFixed(1)}% of ${parent.n.toLowerCase()}`;
    else h += `<br>${(100 * dd.v / total).toFixed(1)}% of ${title.toLowerCase()}`;
    if (dd.path.length === 1 && dd.children && drillRoot(dd.path[0]).basis) h += `<br><i>Breakdown on a ${drillRoot(dd.path[0]).basis.split(' (')[0]} basis; boxes scaled to the ${usdm(dd.v)} balance-of-payments figure</i>`;
    if (dd.has) h += `<br><i>${dd.children ? 'Click the heading to close' : 'Click to break down'}</i>`;
    return h;
  };
  cell.append('rect').attr('width', d => d.x1 - d.x0).attr('height', d => d.y1 - d.y0).attr('rx', 3)
    .attr('fill', d => d.children ? d3.interpolateRgb(d.data.colour, DDPalette.token('surface', '#ffffff'))(0.78) : d.data.colour)
    .attr('stroke', d => d.children ? d.data.colour : 'var(--surface)').attr('stroke-width', d => d.children ? 1.2 : 1)
    .attr('class', d => d.data.has ? 'zoom' : null)
    .on('mousemove', (e, d) => showTip(tipHtml(d), e)).on('mouseleave', hideTip)
    .on('click', (e, d) => { e.stopPropagation(); if (d.data.has) { hideTip(); toggleOpen(d.data.path); } });
  cell.each(function (d, i) {
    const w = d.x1 - d.x0, h = d.y1 - d.y0, c = d3.select(this), dd = d.data;
    const open = !!d.children;
    if (w < (open ? 40 : 58) || h < (open ? 18 : 30)) return;
    const id = `clip-${title.replace(/\W/g, '')}-${i}`;
    c.append('clipPath').attr('id', id).append('rect').attr('width', Math.max(0, w - 6)).attr('height', open ? 20 : h);
    const t = c.append('g').attr('clip-path', `url(#${id})`).style('pointer-events', 'none');
    const dark = !open && isDark(dd.colour);
    const fg = open ? d3.color(dd.colour).darker(0.8) : (dark ? 'var(--surface)' : 'var(--ink)');
    const fg2 = open ? d3.color(dd.colour).darker(0.4) : (dark ? 'rgba(255,255,255,.85)' : 'rgba(0,0,0,.65)');
    const words = dd.n.replace(/\s*\(.*$/, '').split(' ');
    let label = dd.n;
    const extra = open ? (` · ${usdm(dd.v)}`.length * 6.5 + 14) : 0;
    for (let k = words.length; k >= 1 && label.length * 8.4 + extra > w - 12; k--) label = words.slice(0, k).join(' ');
    label = label.replace(/\s*(&|and|of|for)$/, '');
    if (label.length * 8.4 + extra > w - 12) { const n = Math.floor((w - 12 - extra) / 8.4) - 1; if (n >= 3) label = label.slice(0, n) + '…'; }
    if (open) {
      /* heading strip: name · value ▾  — clicking it closes the box */
      t.append('text').attr('x', 7).attr('y', 14).attr('class', 'cl').attr('fill', fg).text(label + '  ▾');
      if (w > 150) t.append('text').attr('x', w - 9).attr('y', 14).attr('text-anchor', 'end').attr('class', 'cv').attr('fill', fg2).text(usdm(dd.v));
      return;
    }
    t.append('text').attr('x', 7).attr('y', 16).attr('class', 'cl').attr('fill', fg).text(label);
    const share = d.parent && d.parent.depth ? 100 * dd.v / d3.sum(d.parent.children, c => c.data.v) : 100 * dd.v / total;
    if (h > 44) t.append('text').attr('x', 7).attr('y', 31).attr('class', 'cv').attr('fill', fg2)
      .text(usdm(dd.v) + (w > 130 ? ` · ${share.toFixed(0)}%` : ''));
    if (dd.has && w > 40 && h > 20) t.append('text').attr('x', w - 9).attr('y', h - 6).attr('text-anchor', 'end')
      .attr('font-size', 11).attr('fill', fg2).text('▸');
  });
}

function drawBop() {
  d3.selectAll('#bopSeg button').classed('on', function () { return this.dataset.bv === bopView; });
  d3.select('#chips-bop').style('display', bopView === 'trend' ? null : 'none');
  d3.select('#bopDepthSeg').style('display', bopView === 'trend' ? 'none' : null);
  d3.select('#bopCrumb').style('display', 'none');
  if (bopView === 'trend') return drawBopTrend();
  syncDepthSeg();
  const el = d3.select('#chBop'); el.selectAll('*').remove();
  if (!bopMonths(fy)) return nodata('#chBop', `No balance-of-payments detail for ${fy} — the BPM6 monthly series begins in July 2013.`);
  const partial = bopMonths(fy) < 12, fi = fyIdx();
  d3.select('#bopNote').style('display', partial ? null : 'none')
    .text(`${fy} covers ${bopMonths(fy)} month${bopMonths(fy) === 1 ? '' : 's'} so far — not comparable with full years.`);
  const cred = CREDITS.map(([k, n]) => ({ k, n, v: k === 'sic_other' ? fySum('sic', fy) - fySum('remit_bop', fy) : fySum(k, fy), colour: CRED_COL[k] })).filter(d => d.v > 0);
  const deb = DEBITS.map(([k, n]) => ({ k, n, v: fySum(k, fy), colour: DEB_COL[k] })).filter(d => d.v > 0);
  const tc = d3.sum(cred, d => d.v), td = d3.sum(deb, d => d.v), bal = tc - td;

  /* open boxes need room: grow the chart with the deepest open level */
  const depth = d3.max([0, ...[...bopOpen].map(k => k.split('.').length)]);
  const W = el.node().clientWidth || 1100;
  const H = W < 600 ? 420 + 110 * depth : Math.max(300, Math.min(400 + 90 * depth, W * (0.34 + 0.08 * depth)));
  const gap = 34, hdr = 42;
  const wc = Math.round((W - gap) * tc / (tc + td)), wd = W - gap - wc;
  const svg = el.append('svg').attr('width', W).attr('height', H).style('display', 'block');
  const sub = t => usdm(t) + (partial ? ` · ${bopMonths(fy)} months` : '');
  nestedPanel(svg, sideTree(cred, fi), 0, hdr, wc, H - hdr, 'Dollars in', tc, sub(tc), fi);
  nestedPanel(svg, sideTree(deb, fi), wc + gap, hdr, wd, H - hdr, 'Dollars out', td, sub(td), fi);
  /* the balance, in the gap */
  const gx = wc + gap / 2;
  svg.append('line').attr('x1', gx).attr('x2', gx).attr('y1', hdr).attr('y2', H).attr('stroke', 'var(--line)');
  const bt = svg.append('text').attr('x', gx).attr('y', H / 2 + hdr / 2).attr('text-anchor', 'middle')
    .attr('transform', `rotate(-90 ${gx} ${H / 2 + hdr / 2})`).attr('font-size', 11).attr('font-weight', 800)
    .attr('fill', bal < 0 ? 'var(--negative)' : 'var(--green-700)');
  bt.text(`${bal < 0 ? 'Deficit' : 'Surplus'} ${usdm(Math.abs(bal))}`);
  /* what is open, and a way to close it all */
  if (bopOpen.size) {
    const crumb = d3.select('#bopCrumb').style('display', null).html('');
    const tops = [...new Set([...bopOpen].map(k => k.split('.')[0]))];
    crumb.append('span').attr('class', 'here').text('Open: ' + tops.map(k => TOP_NAME[k]).join(', '));
    crumb.append('a').text('Collapse all').on('click', () => { bopOpen.clear(); drawBop(); writeHash(true); });
    const g = tops.find(k => drillRoot(k) && drillRoot(k).basis);
    if (g) crumb.append('span').attr('class', 'basis').text(`${TOP_NAME[g]} breakdown: ${drillRoot(g).basis}`);
  }
}
function drawBopTrend() {
  chips('bop', drawBopTrend);
  d3.select('#bopNote').style('display', 'none');
  multiLine('bop', '#chBop', { yFmt: usdBn, fmt: v => usdm(v), hFrac: 0.30,
    m: { t: 16, r: 130, b: 28, l: 56 } });
}

function drawRemit() {
  if (!D.remit || !D.remit.length) return nodata('#chRemit', 'No remittance data.');
  const rows = D.remit.filter(r => r[1] === fy).sort((a, b) => b[2] - a[2]);
  if (!rows.length) return nodata('#chRemit', 'No remittances for ' + fy + '.');
  d3.select('#remitNote').style('display', fyPartial(fy) ? null : 'none')
    .text(`${fy} is not a complete year — these totals cover ${fyMonths(fy)} month` +
          `${fyMonths(fy) === 1 ? '' : 's'} only, so they are not comparable with earlier years.`);
  const el = d3.select('#chRemit'); el.selectAll('*').remove();
  const W = el.node().clientWidth || 1100;
  const H = Math.max(240, rows.length * 24 + 40), m = { t: 10, r: 96, b: 24, l: 190 };
  const svg = el.append('svg').attr('width', W).attr('height', H).style('display', 'block');
  const x = d3.scaleLinear().domain([0, d3.max(rows, r => r[2]) * 1.06]).range([m.l, W - m.r]);
  const y = d3.scaleBand().domain(rows.map(r => r[0])).range([m.t, H - m.b]).padding(.24);
  svg.append('g').attr('transform', `translate(0,${H - m.b})`).attr('class', 'axis')
    .call(d3.axisBottom(x).ticks(Math.floor((W - m.r) / 110)).tickFormat(d3.format('~s')));
  svg.append('g').attr('transform', `translate(${m.l},0)`).attr('class', 'axis').call(d3.axisLeft(y));
  const tot = d3.sum(rows, r => r[2]);
  svg.selectAll('rect.b').data(rows).join('rect').attr('class', 'b')
    .attr('x', m.l).attr('y', r => y(r[0])).attr('height', y.bandwidth())
    .attr('width', r => Math.max(0, x(r[2]) - m.l)).attr('fill', 'var(--green-700)').attr('rx', 3)
    .on('mousemove', (e, r) => showTip(`<b>${r[0]}</b><br>${usdm(r[2])} in ${r[1]}<br>${(100 * r[2] / tot).toFixed(1)}% of total`, e))
    .on('mouseleave', hideTip);
  svg.selectAll('text.v').data(rows).join('text').attr('class', 'v cv')
    .attr('x', r => x(r[2]) + 6).attr('y', r => y(r[0]) + y.bandwidth() / 2 + 3)
    .attr('fill', 'var(--muted)').text(r => usdm(r[2]));
}

/* ---------------- chart: emigration ----------------
   The other end of the remittance story, from three warehouse tables nothing
   drew. One thing the source does that has to be handled rather than trusted:
   diaspora_destinations carries year = -1 on 197 rows, which is not a year
   but the cumulative total since records began. The payload keeps it in its
   own block for exactly that reason, and the destinations view is that total
   - 8.67 million people - said as a total rather than folded into a series
   whose years would then each be roughly double. */
let emigMode = 'dest';

function wireEmig() {
  d3.selectAll('#emigMode button').on('click', function () {
    emigMode = this.dataset.em;
    drawEmig();
  });
}

function drawEmig() {
  const M = window.DD_MIGRATION;
  if (!M) return nodata('#chEmig', 'No emigration data.');
  d3.selectAll('#emigMode button').classed('on', function () {
    return this.dataset.em === emigMode;
  });

  const el = d3.select('#chEmig'); el.selectAll('*').remove();
  const W = el.node().clientWidth || 1100;

  if (emigMode === 'skill') return emigSkill(M, el, W);
  if (emigMode === 'occ') return emigBars(M.occupation.rows.slice(0, 20), el, W,
    'Registered emigrants by occupation, 2024',
    'The twenty largest of ' + M.occupation.rows.length + ' occupations. One '
    + 'year only \u2014 the Bureau publishes this cut for 2024 alone.');

  const tot = d3.sum(M.total.rows, r => r[2]);
  return emigBars(M.total.rows.slice(0, 20).map(r => [r[0], r[2]]), el, W,
    'Registered emigrants since records began, by destination',
    d3.format(',')(tot) + ' people across ' + M.total.rows.length + ' countries. '
    + 'This is the cumulative total the source publishes, not a single year: '
    + M.annual.rows.length + ' annual rows exist from 2011 and are a different '
    + 'universe, so the two are never added.');
}

function emigBars(rows, el, W, title, note) {
  d3.select('#emigNote').text(note);
  const H = Math.max(240, rows.length * 22 + 40), m = { t: 22, r: 96, b: 24, l: 190 };
  const svg = el.append('svg').attr('width', W).attr('height', H).style('display', 'block');
  const x = d3.scaleLinear().domain([0, d3.max(rows, r => r[1]) * 1.06]).range([m.l, W - m.r]);
  const y = d3.scaleBand().domain(rows.map(r => r[0])).range([m.t, H - m.b]).padding(.24);
  svg.append('text').attr('x', m.l).attr('y', 12).attr('font-size', 10)
    .attr('fill', 'var(--muted-2)').text(title);
  svg.append('g').attr('transform', `translate(0,${H - m.b})`).attr('class', 'axis')
    .call(d3.axisBottom(x).ticks(Math.floor((W - m.r) / 110)).tickFormat(d3.format('~s')));
  svg.append('g').attr('transform', `translate(${m.l},0)`).attr('class', 'axis')
    .call(d3.axisLeft(y));
  const tot = d3.sum(rows, r => r[1]);
  svg.selectAll('rect.b').data(rows).join('rect').attr('class', 'b')
    .attr('x', m.l).attr('y', r => y(r[0])).attr('height', y.bandwidth())
    .attr('width', r => Math.max(0, x(r[1]) - m.l))
    .attr('fill', 'var(--green-700)').attr('rx', 3)
    .on('mousemove', (e, r) => showTip(`<b>${r[0]}</b><br>${d3.format(',')(r[1])}`
      + `<br>${(100 * r[1] / tot).toFixed(1)}% of those shown`, e))
    .on('mouseleave', hideTip);
  svg.selectAll('text.v').data(rows).join('text').attr('class', 'v cv')
    .attr('x', r => x(r[1]) + 6).attr('y', r => y(r[0]) + y.bandwidth() / 2 + 3)
    .attr('fill', 'var(--muted)').text(r => d3.format('~s')(r[1]));
}

function emigSkill(M, el, W) {
  const rows = M.skill.rows;
  const years = [...new Set(rows.map(r => r[0]))].sort((a, b) => a - b);
  const levels = [...new Set(rows.map(r => r[2]))];
  d3.select('#emigNote').text(
    'Registered emigrants by skill level, ' + years[0] + ' to ' + years[years.length - 1]
    + '. The Bureau\u2019s own categories, which are about the job applied for '
    + 'rather than the qualification held.');
  const H = 340, m = { t: 18, r: 150, b: 26, l: 58 };
  const svg = el.append('svg').attr('width', W).attr('height', H).style('display', 'block');
  const byLevel = d3.group(rows, r => r[2]);
  const x = d3.scaleLinear().domain(d3.extent(years)).range([m.l, W - m.r]);
  const y = d3.scaleLinear().domain([0, d3.max(rows, r => r[3])]).nice()
    .range([H - m.b, m.t]);
  const colour = window.DDPalette
    ? window.DDPalette.ordinal(levels) : () => 'var(--green-700)';
  svg.append('g').attr('transform', `translate(0,${H - m.b})`).attr('class', 'axis')
    .call(d3.axisBottom(x).ticks(8).tickFormat(d3.format('d')));
  svg.append('g').attr('transform', `translate(${m.l},0)`).attr('class', 'axis')
    .call(d3.axisLeft(y).ticks(6).tickFormat(d3.format('~s')));
  levels.forEach((lv, i) => {
    const series = (byLevel.get(lv) || []).slice().sort((a, b) => a[0] - b[0]);
    svg.append('path').datum(series).attr('fill', 'none')
      .attr('stroke', colour(lv)).attr('stroke-width', 2)
      .attr('d', d3.line().x(r => x(r[0])).y(r => y(r[3])));
    const last = series[series.length - 1];
    if (last) {
      svg.append('text').attr('x', W - m.r + 6).attr('y', y(last[3]) + 3)
        .attr('font-size', 11).attr('fill', colour(lv)).text(lv);
    }
  });
}

/* ---------------- charts: the long run ----------------
   Annual series from data/history_data.js, dated mid-year. A NULL in a
   series is a deliberate gap - a change of definition, of index base or of
   territory - and the line breaks there rather than joining across it. */
const yLbl = d => d.slice(0, 4);
function drawGdpLong() {
  d3.selectAll('#gdpLongSeg button').classed('on', function () { return this.dataset.gv === gdpView; });
  if (gdpView === 'growth') {
    return multiLine('gdplong', '#chGdpLong', { annual: true, fmt: v => num(v, 1) + '%', dLbl: d => 'FY' + yLbl(d),
      yFmt: d => d + '%', m: { t: 16, r: 120, b: 28, l: 46 } });
  }
  const pts = S.gdp_level; if (!pts) return nodata('#chGdpLong', 'No GDP data.');
  const f = frame('#chGdpLong', 0.3, { t: 22, r: 30, b: 28, l: 52 });
  const x = xTime(f, d3.extent(pts, p => dt(p[0])));
  const y = d3.scaleLog().domain([d3.min(pts, p => p[1]) * 0.9, d3.max(pts, p => p[1]) * 1.1])
    .range([f.H - f.m.b, f.m.t]);
  const tr = v => 'Rs ' + (v >= 1e6 ? (v / 1e6).toFixed(v >= 1e7 ? 0 : 1) + ' tn' : Math.round(v / 1e3) + ' bn');
  // axis labels without the currency, which goes in the axis title: "Rs 10 tn"
  // did not fit the left margin on a phone
  const ax = v => v >= 1e6 ? (v / 1e6) + ' tn' : (v / 1e3) + ' bn';
  f.svg.append('g').attr('transform', `translate(0,${f.H - f.m.b})`).attr('class', 'axis')
    .call(d3.axisBottom(x).ticks(d3.timeYear.every(f.narrow ? 20 : 10)).tickFormat(d3.timeFormat('%Y')));
  f.svg.append('g').attr('transform', `translate(${f.m.l},0)`).attr('class', 'axis')
    .call(d3.axisLeft(y).tickValues([5e5, 1e6, 2e6, 5e6, 1e7]).tickFormat(ax))
    .call(g => g.selectAll('.tick line').clone().attr('x2', f.W - f.m.r - f.m.l).attr('class', 'gl'));
  f.svg.append('text').attr('x', f.m.l).attr('y', f.m.t - 4).attr('font-size', 10)
    .attr('fill', 'var(--muted-2)').text('Rupees, 2005-06 prices');
  linePath(f, pts, x, y, col('gdp_growth'), 2.4);
  hoverLayer(f, x, pts.map(p => p[0]), d => `<b>FY${yLbl(d)}</b><br>GDP ${tr(pts.find(p => p[0] === d)[1])}` +
    ' at 2005-06 factor cost');
}
function drawMoneyLong() {
  chips('moneylong', drawMoneyLong);
  multiLine('moneylong', '#chMoneyLong', { annual: true, fmt: v => v == null ? '—' : num(v, 1) + '%', dLbl: yLbl,
    yFmt: d => d + '%', m: { t: 16, r: 130, b: 28, l: 46 } });
}
function drawFiscal() {
  chips('fiscal', drawFiscal);
  multiLine('fiscal', '#chFiscal', { annual: true, fmt: v => v == null ? '—' : num(v, 1) + '% of GDP', dLbl: yLbl,
    yFmt: d => d + '%', m: { t: 16, r: 140, b: 28, l: 46 } });
}
function drawDebt() {
  multiLine('debt', '#chDebt', { annual: true, fmt: v => v == null ? '—' : num(v, 1) + '% of GDP', dLbl: yLbl,
    yFmt: d => d + '%', m: { t: 16, r: 110, b: 28, l: 46 } });
}
/* One indicator, many countries. The series are swapped into S under the
   country codes each time the indicator changes, so the chips, the labels and
   the CSV all work as they do for every other chart here. */
function peerSeries() {
  const P = (H && H.peers) || { indicators: [], countries: [], data: {} };
  const ind = P.indicators.find(i => i.code === peerInd) || P.indicators[0];
  if (!ind) return null;
  peerInd = ind.code;
  P.countries.forEach(c => {
    S[c.code] = (P.data[ind.code] || {})[c.code] || [];
    SER[c.code] = [c.code === 'PAK' ? 'Pakistan' : c.name, PEER_COL[c.code] || 'var(--muted)'];
  });
  return ind;
}
function drawPeers() {
  const P = (H && H.peers) || null;
  if (!P) return nodata('#chPeers', 'No comparison data.');
  const sel = d3.select('#peerInd');
  if (sel.selectAll('option').empty()) {
    sel.selectAll('option').data(P.indicators).join('option').attr('value', d => d.code)
      .text(d => d.label + ' — ' + d.unit);
    sel.on('change', function () { peerInd = this.value; drawPeers(); writeHash(false); });
  }
  const ind = peerSeries(); sel.property('value', ind.code);
  CH.peers.avail = P.countries.map(c => c.code);
  chips('peers', drawPeers);
  multiLine('peers', '#chPeers', { fmt: v => v == null ? '—' : num(v, ind.dp), dLbl: yLbl,
    zero: false, emph: 'PAK', annual: true, m: { t: 16, r: 130, b: 28, l: 54 },
    dash: k => PEER_AGG[k] ? '4 3' : null,
    yFmt: d => d3.format('~s')(d) });
  d3.select('#peerUnit').text(ind.unit);
}
function setGdpView(v) { gdpView = v; drawGdpLong(); writeHash(false); }

/* ---------------- charts: money & banks ---------------- */
function drawMoney() {
  chips('money', drawMoney);
  multiLine('money', '#chMoney', { yFmt: d => d3.format('~s')(d / 1000), fmt: v => 'Rs ' + bn(v / 1000),
    m: { t: 16, r: 130, b: 28, l: 58 },
    before: f => f.svg.append('text').attr('x', f.m.l).attr('y', f.m.t - 4).attr('font-size', 10)
      .attr('fill', 'var(--muted-2)')
      .text(moneyPrice === 'real' ? 'Rs trillion, ' + DDDeflate.base + ' prices' : 'Rs trillion') });
}
function drawNpl() {
  if (!S.npl_ratio) return nodata('#chNpl', 'No non-performing loan data.');
  const f = frame('#chNpl', 0.24, { t: 16, r: 70, b: 28, l: 44 });
  const pts = S.npl_ratio;
  const x = xTime(f, d3.extent(pts, p => dt(p[0])));
  const y = d3.scaleLinear().domain([0, d3.max(pts, p => p[1]) * 1.12]).nice().range([f.H - f.m.b, f.m.t]);
  axes(f, x, y, d => d + '%');
  f.svg.append('path').datum(pts).attr('fill', col('npl_ratio')).attr('opacity', .12)
    .attr('d', d3.area().x(p => x(dt(p[0]))).y0(y(0)).y1(p => y(p[1])));
  linePath(f, pts, x, y, col('npl_ratio'), 2.2);
  endLabel(f, x, y, pts[pts.length - 1], col('npl_ratio'), pts[pts.length - 1][1].toFixed(1) + '%'); placeLabels(f);
  const lvl = {}; (S.npl_level || []).forEach(p => lvl[p[0]] = p[1]);
  hoverLayer(f, x, pts.map(p => p[0]), d => `<b>${mLbl(d)}</b><br>${at('npl_ratio', d).toFixed(2)}% of gross advances` +
    (lvl[d] ? `<br>Rs ${bn(lvl[d] / 1000)} outstanding` : ''));
}

/* ---------------- KPIs ---------------- */
function kpi(l, val, sub, cls) {
  return `<div class="kpi"><div class="lbl">${l}</div><div class="val">${val}</div>` +
    (sub ? `<div class="sub${cls ? ' ' + cls : ''}">${sub}</div>` : '') + '</div>';
}
function last(k) { const s = S[k]; return s && s.length ? s[s.length - 1] : null; }
function yoy(k) {
  const s = S[k]; if (!s || s.length < 13) return null;
  const l = s[s.length - 1], prev = s.find(p => p[0].slice(0, 7) === (+l[0].slice(0, 4) - 1) + l[0].slice(4, 7));
  return prev && prev[1] ? 100 * (l[1] / prev[1] - 1) : null;
}
const fyMonths = f => (D.remit_months && D.remit_months[f]) || 12;
const fyPartial = f => fyMonths(f) < 12;
function drawKpis() {
  const u = last('usd'), c = last('cpi_nat'), p = last('pol_target'), r = last('res_sbp');
  const cov = importCover(), cv = cov.length ? cov[cov.length - 1] : null;
  const dep = yoy('usd');
  const remFy = D.remit.filter(x => x[1] === fy).reduce((a, b) => a + b[2], 0);
  d3.select('#kpis').html([
    kpi('Rupees per US$', u ? num(u[1], 1) : '—', u ? mLbl(u[0]) + (dep != null ? ` · ${pct(dep)} in a year` : '') : '', dep > 0 ? 'neg' : 'pos'),
    kpi('Inflation', c ? c[1].toFixed(1) + '%' : '—', c ? 'National CPI, ' + mLbl(c[0]) : ''),
    kpi('Policy rate', p ? p[1].toFixed(2) + '%' : '—', p ? 'set ' + mLbl(p[0]) : ''),
    kpi('SBP reserves', r ? usdm(r[1]) : '—', cv ? cv[1].toFixed(1) + ' months of imports' : '', cv && cv[1] < 3 ? 'neg' : ''),
    kpi('Remittances', remFy ? usdm(remFy) : '—', fy ? fy + (fyPartial(fy) ? ` · ${fyMonths(fy)} mths only` : '') : '')
  ].join(''));
}

/* ---------------- CSV ---------------- */
function pairTable(keys) {
  const dates = new Set();
  keys.forEach(k => (S[k] || []).forEach(p => dates.add(p[0])));
  const idx = {}; keys.forEach(k => { idx[k] = {}; (S[k] || []).forEach(p => idx[k][p[0]] = p[1]); });
  return [['date', ...keys], ...[...dates].sort().map(d => [d, ...keys.map(k => idx[k][d] ?? '')])];
}
/* the breakdown on screen, every fiscal year, one row per node with its depth */
function drillCSV() {
  const fys = D.drill.fys, rows = [['top', 'level', 'item', ...fys.map(f => f + '_mn_usd')]];
  const tops = [...new Set([...bopOpen].map(k => k.split('.')[0]))];
  tops.forEach(k => {
    const walk = (n, depth) => { rows.push([TOP_NAME[k], depth, n.n, ...(n.v || fys.map(() => null))]); (n.ch || []).forEach(c => walk(c, depth + 1)); };
    (drillRoot(k).ch || []).forEach(c => walk(c, 1));
  });
  return ['current-account-breakdown-' + tops.join('-'), rows];
}
const CSV = {
  usd:    () => ['pkr-usd', [['date', 'pkr_per_usd'], ...S.usd]],
  reer:   () => ['effective-exchange-rates', pairTable(CH.reer.avail)],
  cpi:    () => ['inflation-yoy', pairTable(CH.cpi.avail)],
  food:   () => ['inflation-components-yoy', pairTable(CH.food.avail)],
  cityprices: () => CITY_CARDS.cityprices.csv(),
  materials: () => CITY_CARDS.materials.csv(),
  wages:  () => CITY_CARDS.wages.csv(),
  policy: () => ['policy-rates', pairTable(CH.policy.avail)],
  kibor:  () => ['kibor-month-end', pairTable(CH.kibor.avail)],
  spread: () => ['lending-deposit-rates', pairTable(CH.spread.avail)],
  res:    () => ['fx-reserves', pairTable(CH.res.avail)],
  bop:    () => bopView === 'tree' && bopOpen.size ? drillCSV()
                : ['balance-of-payments-monthly', pairTable(['gx','gm','sx','sm','pic','pid','sic','remit_bop','sid','ca'])],
  remit:  () => ['remittances-by-source', [['source', 'fiscal_year', 'mn_usd'], ...D.remit]],
  money:  () => ['monetary-aggregates', pairTable(CH.money.avail)],
  banklend: () => ['bank-lending-' + (blUnit === 'gdp' ? 'pct-gdp' : 'rs-trillion'), pairTable(CH.banklend.avail)],
  agricredit: () => acCSV(),
  npl:    () => ['non-performing-loans', pairTable(['npl_ratio', 'npl_level'])],
  gdplong: () => ['real-gdp-since-fy50', pairTable(['gdp_level', 'gdp_growth'])],
  moneylong: () => ['money-and-inflation-since-1950', pairTable(CH.moneylong.avail)],
  fiscal: () => ['public-finances-since-1950', pairTable(CH.fiscal.avail)],
  debt:   () => ['public-debt-since-1951', pairTable(['imf_debt'])],
  /* The levels, in each mineral's own unit, rather than the index drawn. */
  mining: () => ['mineral-extraction', [['mineral', 'unit', 'fiscal_year', 'quantity'],
    ...CH.mining.avail.flatMap(k => ((M[k] || {}).levels || []).map(([fy, v]) => [lbl(k), M[k].unit, fy, v]))]],
  cropprice: () => ['crop-wholesale-prices-' + cropPrice, pairTable(CH.cropprice.avail)],
  emissions: () => ['emissions-by-sector', pairTable(CH.emissions.avail)],
  peers:  () => { const ind = peerSeries();
    return ['peers-' + ind.code.toLowerCase().replace(/\./g, '-'), pairTable(CH.peers.avail)]; },
  /* The emigration card shipped with a CSV button and no entry here, so the
     button did nothing. It was not visible as a fault: the old initCsv bound
     every .csvbtn and returned quietly on a key it did not know, and only
     filtering the binding per module made the gap show up as an unbound
     button. Exports whichever of the three views is on screen, as bop does. */
  emig:   () => {
    const M = window.DD_MIGRATION || {};
    if (emigMode === 'skill') return ['emigrants-by-skill',
      [['year', 'mode', 'skill_level', 'emigrants'], ...(M.skill || {}).rows || []]];
    if (emigMode === 'occ') return ['emigrants-by-occupation',
      [['occupation', 'emigrants'], ...(M.occupation || {}).rows || []]];
    return ['emigrants-by-destination-cumulative',
      [['country', 'continent', 'emigrants'], ...(M.total || {}).rows || []]];
  }
};
const toCSV = rows => rows.map(r => r.map(v => { const s = v == null ? '' : String(v);
  return /[",\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s; }).join(',')).join('\n');
function provHead(card, view) {
  if (!card || !window.DDProv) return '';
  const esc = v => { v = String(v == null ? '' : v);
    return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; };
  const L = window.DDProv.header(card, view);
  return L.length ? L.map(r => r.map(esc).join(',')).join('\n') + '\n#\n' : '';
}
function downloadCSV(name, rows, card, view) {
  const b = new Blob([provHead(card, view) + toCSV(rows)], { type: 'text/csv;charset=utf-8' });
  const a = document.createElement('a'); a.href = URL.createObjectURL(b); a.download = name + '.csv';
  document.body.appendChild(a); a.click(); document.body.removeChild(a);
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
function initCsv() {
  /* Filtered, not guarded: d3's .on() replaces the handler, so binding every
     .csvbtn would leave the other two modules' buttons doing nothing. */
  d3.selectAll('.csvbtn').filter(function () { return this.dataset.csv in CSV; })
    .on('click', function () {
    const f = CSV[this.dataset.csv]; if (!f) return;
    const card = this.closest('.card');
    const city = CITY_CARDS[this.dataset.csv];
    if (city && !city.ready()) return;                        // still loading
    const [name, rows, view] = f(); downloadCSV(name, rows, card && card.id, view);
  });
}

/* ---------------- share ---------------- */
function initShare() {
  document.querySelectorAll('.card[id]').forEach(card => {
    if (card.querySelector('.sharebtn')) return;   // another module got there
    const b = document.createElement('button');
    b.className = 'sharebtn'; b.textContent = 'Share';
    b.style.right = card.querySelector('.csvbtn') ? '76px' : '14px';
    b.addEventListener('click', () => {
      const p = new URLSearchParams(location.hash.replace(/^#/, '')); p.set('at', card.id);
      const url = location.origin + location.pathname + '#' + p.toString();
      navigator.clipboard && navigator.clipboard.writeText(url);
      b.textContent = 'Copied'; b.classList.add('ok');
      setTimeout(() => { b.textContent = 'Share'; b.classList.remove('ok'); }, 1400);
    });
    card.appendChild(b);
  });
}

/* ---------------- topics, hash, wiring ---------------- */
const TOPIC_CHARTS = { rupee:['reer'], prices:['cpi','food'], rates:['policy','kibor','spread'],
                       external:['res','bop'], money:['money','banklend'], longrun:['moneylong','fiscal'],
                       peers:['peers'], resources:['mining','cropprice','emissions'] };
function applyTopic(k, push) {
  topic = k;
  const t = TOPICS.find(x => x.k === k);
  d3.selectAll('#topicList .topic-item').classed('on', function () { return this.dataset.k === k; });
  d3.select('#topicDesc').text(t.desc);
  d3.select('#topicMeta').html('<b>Sources.</b> '+((window.DDProv&&window.DDProv.topicMeta(topic))||t.meta));
  /* per-topic sidebar controls */
  d3.select('#sideScale').style('display', k === 'rupee' ? null : 'none');
  d3.select('#sideFy').style('display', k === 'external' ? null : 'none');
  /* data-topic="all" is the KPI strip, shown whatever the topic - not the
     retired Everything view */
  d3.selectAll('[data-topic]').classed('topic-hidden', function () {
    return this.dataset.topic !== k && this.dataset.topic !== 'all';
  });
  if (!applyingHash) writeHash(push);
  drawKpis();
  if (TOPIC_DRAWS[k]) TOPIC_DRAWS[k]();
  if (push) window.scrollTo({ top: 0, behavior: 'smooth' });
}
function setScale(v) { scale = v;
  d3.selectAll('#scaleSeg button').classed('on', function () { return this.dataset.sc === v; });
  drawUsd(); writeHash(false); }
function setFy(v) { fy = v; d3.select('#fySelect').property('value', v); syncFySliders();
  drawRemit(); drawBop(); drawKpis(); writeHash(false); }
/* the in-card year sliders mirror the sidebar select; fys is oldest -> newest */
function syncFySliders() {
  d3.selectAll('.fySlider').property('value', fys.indexOf(fy));
  d3.selectAll('.yr-lbl[data-for]').text(fy + (fyPartial(fy) ? ` · ${fyMonths(fy)} mth${fyMonths(fy) === 1 ? '' : 's'}` : ''));
}
function initFySliders() {
  d3.selectAll('.fySlider').attr('min', 0).attr('max', fys.length - 1).attr('step', 1)
    .on('input', function () { setFy(fys[+this.value]); });
  /* the treemap has nothing before the BPM6 series starts (Jul-2013); its slider begins there */
  const firstBop = fys.findIndex(f => bopMonths(f) > 0);
  if (firstBop > 0) d3.select('#bopYr').attr('min', firstBop);
  syncFySliders();
}
function setBopView(v) { bopView = v; drawBop(); writeHash(false); }

function writeHash(push) {
  if (applyingHash) return;
  const p = new URLSearchParams(); p.set('t', topic);
  if (topic === 'rupee' && scale !== 'log') p.set('sc', scale);
  if (topic === 'external' && fy && fys.length && fy !== defaultFy()) p.set('fy', fy);
  if (topic === 'external' && bopView !== 'tree') p.set('bv', bopView);
  if (topic === 'external' && bopView === 'tree' && bopOpen.size) p.set('bz', [...bopOpen].sort().join('|'));
  if (topic === 'peers' && peerInd !== 'NY.GDP.PCAP.PP.KD') p.set('pi', peerInd);
  if (topic === 'longrun' && gdpView !== 'level') p.set('gv', gdpView);
  if (topic === 'money' && moneyPrice === 'real') p.set('mp', 'real');
  if (topic === 'prices') eachCityCard(c => c.toHash(p));
  if (topic === 'money' && blUnit !== 'gdp') p.set('bu', blUnit);
  if (topic === 'money' && acView !== 'cls') p.set('av', acView);
  if (topic === 'money' && acReal) p.set('ar', 'real');
  const charts = TOPIC_CHARTS[topic] || [];
  charts.forEach(c => { if (!isDefault(c)) p.set('c_' + c, [...SEL[c]].join('.')); });
  const hv = '#' + p.toString(); _lastNavHash = hv;
  try { if (push && history.pushState) history.pushState(null, '', hv);
        else if (history.replaceState) history.replaceState(null, '', hv);
        else location.hash = hv; } catch (e) { location.hash = hv; }
}
function readHashRaw() { let h = '';
  try { h = decodeURIComponent(location.hash.replace(/^#/, '')); } catch (e) { h = location.hash.replace(/^#/, ''); }
  return h.includes('=') ? h : (h ? 't=' + h : ''); }
function readHash() {
  const raw = readHashRaw(); if (!raw) return { t: window.DDEcon.defaultTopic };
  const o = {}; new URLSearchParams(raw).forEach((v, k) => o[k] = v);
  if (!o.t) o.t = window.DDEcon.defaultTopic; return o;
}
function applyStateFromHash() {
  if (_lastNavHash && '#' + new URLSearchParams(readHashRaw()).toString() === _lastNavHash) return;
  const o = readHash();
  const k = window.DDEcon.current();
  if (MINE.indexOf(k) < 0) { standDown(); return; }
  (document.getElementById('pageFoot')||{style:{}}).style.display='';
  applyingHash = true;
  Object.keys(CH).forEach(c => {
    const v = o['c_' + c];
    SEL[c] = new Set(v ? v.split('.').filter(x => CH[c].avail.includes(x)) : CH[c].def);
    if (!SEL[c].size) SEL[c] = new Set(CH[c].def);
  });
  eachCityCard(c => c.fromHash(o));
  setBankLend(o.bu === 'pkr' ? 'pkr' : 'gdp');
  acView = o.av === 'prov' ? 'prov' : 'cls';
  acReal = o.ar === 'real' && !!window.DDDeflate && DDDeflate.available;
  if (o.bv === 'trend' || o.bv === 'tree') bopView = o.bv;
  if (o.pi) peerInd = o.pi;
  gdpView = o.gv === 'growth' ? 'growth' : 'level';
  if ((o.mp === 'real') !== (moneyPrice === 'real')) setMoneyPrice(o.mp === 'real' ? 'real' : 'nom');
  bopOpen = new Set();
  if (o.bz) o.bz.split('|').forEach(s => { const p = s.split('.').map((x, i) => i ? +x : x);
    if (drillRoot(p[0]) && p.slice(1).every(Number.isInteger) && drillNode(p)) {
      for (let i = 1; i <= p.length; i++) bopOpen.add(pathKey(p.slice(0, i)));   // ancestors must be open too
    } });
  applyTopic(k, false);
  if (o.sc) setScale(o.sc);
  if (o.fy && fys.includes(o.fy)) setFy(o.fy);
  applyingHash = false;
  writeHash(false);
  if (o.at) { const el = document.getElementById(o.at);
    if (el) setTimeout(() => el.scrollIntoView({ behavior: 'smooth', block: 'start' }), 140); }
}
function initTopics() {
  // The topic list is the shell's: one list, fifteen topics, three modules.
  window.DDEcon.register({ topics: TOPICS, groups: TOPIC_GROUPS });
  d3.selectAll('#scaleSeg button').on('click', function () { setScale(this.dataset.sc); });
  d3.selectAll('#bopSeg button').on('click', function () { setBopView(this.dataset.bv); });
  d3.selectAll('#bopDepthSeg button').on('click', function () { openToDepth(+this.dataset.depth); });
  d3.selectAll('#gdpLongSeg button').on('click', function () { setGdpView(this.dataset.gv); });
  d3.selectAll('#mPrice button').on('click', function () { setMoneyPrice(this.dataset.mp); });
  d3.selectAll('#cpPrice button').on('click', function () { setCropPrice(this.dataset.cp); });
  if (window.DDDeflate) d3.select('#cpPrice button[data-cp="real"]').text(DDDeflate.label);
  if (window.DDDeflate) d3.select('#mPrice button[data-mp="real"]').text(DDDeflate.label);
  d3.select('#fySelect').on('change', function () { setFy(this.value); });
  d3.select(window).on('keydown.bop', e => { if (e.key === 'Escape' && bopOpen.size) { bopOpen.clear(); drawBop(); writeHash(true); } });
  window.addEventListener('hashchange', () => { if (!applyingHash) applyStateFromHash(); });
  window.addEventListener('popstate', () => { if (!applyingHash) applyStateFromHash(); });
  eachCityCard(c => c.init()); initAgriCredit();
  d3.selectAll('#blUnit button').on('click', function () { setBankLend(this.dataset.bu); drawBankLend(); writeHash(false); });
  initShare();
  applyStateFromHash();
}
/* Default to the last COMPLETE fiscal year. The newest one is normally partial — at
   the time of writing FY2026-27 holds a single month — and a one-month total labelled
   as a year reads as a 90% collapse in remittances. */
function defaultFy() { const c = fys.filter(f => !fyPartial(f)); return c.length ? c[c.length - 1] : fys[fys.length - 1]; }
function buildFySelect() {
  fys = [...new Set(D.remit.map(r => r[1]))].sort();
  fy = defaultFy();
  d3.select('#fySelect').selectAll('option').data(fys.slice().reverse()).join('option')
    .attr('value', d => d)
    .text(d => d + (fyPartial(d) ? ` (${fyMonths(d)} mth${fyMonths(d) === 1 ? '' : 's'} so far)` : ''));
  d3.select('#fySelect').property('value', fy);
  initFySliders();
}
function buildFoot() {
  d3.select('#pageFoot').html(
    '<b>Sources.</b> Every series on this page comes from the State Bank of Pakistan’s ' +
    '<a href="https://easydata.sbp.org.pk/" target="_blank" rel="noopener">EasyData</a> portal, retrieved ' +
    'through its public API. Exchange rates, reserves, the balance of payments and remittances are SBP’s own ' +
    'compilations; the price indices are produced by the ' +
    '<a href="https://www.pbs.gov.pk/" target="_blank" rel="noopener">Pakistan Bureau of Statistics</a> and ' +
    'redistributed by SBP. Trade figures here are on a <em>payments</em> basis and will not match the ' +
    'customs-basis figures on the Trade Atlas — the two measure different things. Full detail, including every ' +
    'series not charted here, lives in the project’s DuckDB warehouse (<code>sbp_series_catalog</code>, ' +
    '<code>sbp_observations</code>) and can be queried from the <a href="query.html">SQL console</a>.');
}

/* ---------------- charts: farm credit ----------------
   A year's lending is a flow that adds up, so it is stacked bars rather than the
   lines used elsewhere here, and a year SBP did not publish is an empty slot. The
   farm classes are greens and the non-farm ones golds, so the two halves read
   before the five parts do. */
/* ---------------- charts: who banks lend to ----------------
   The payload is Rs billion by quarter. As a share of GDP only the end of June
   is drawn, because GDP is by fiscal year. */
let blUnit = 'gdp';
function setBankLend(unit) {
  blUnit = unit;
  const B = window.DD_DEBT_CREDIT; if (!B) return;
  [['bl_gov', 'bank_gov'], ['bl_priv', 'private'], ['bl_sbp', 'sbp_gov']].forEach(([k, src]) => {
    S[k] = unit === 'gdp'
      ? B.lend[src].filter(p => B.gdp[p[0]]).map(([d, v]) => [d, +(100 * v / B.gdp[d]).toFixed(2)])
      : B.lend[src].map(([d, v]) => [d, +(v / 1000).toFixed(3)]);
  });
}
function drawBankLend() {
  if (!window.DD_DEBT_CREDIT) return nodata('#chBanklend', 'No bank lending data.');
  const gdp = blUnit === 'gdp';
  d3.selectAll('#blUnit button').classed('on', function () { return this.dataset.bu === blUnit; });
  d3.select('#sec-banklend h2 .unit').text(gdp ? '— % of GDP' : '— Rs trillion');
  chips('banklend', drawBankLend);
  multiLine('banklend', '#chBanklend', { hFrac: 0.32, yFmt: d => gdp ? d + '%' : d,
    fmt: v => v == null ? '—' : gdp ? v.toFixed(1) + '%' : 'Rs ' + v.toFixed(1) + ' tn',
    dash: k => k === 'bl_sbp' ? '5 4' : null, m: { t: 16, r: 170, b: 28, l: 46 } });
}

let acView = 'cls', acReal = false;
const AC_SETS = {
  cls: [['farm_subsistence', 'Farm, subsistence holdings', DDPalette.greenStops[7]],
        ['farm_economic', 'Farm, economic holdings', DDPalette.greenStops[4]],
        ['farm_above_economic', 'Farm, larger holdings', DDPalette.greenStops[2]],
        ['nonfarm_small', 'Non-farm, small', DDPalette.goldStops[4]],
        ['nonfarm_large', 'Non-farm, large', DDPalette.goldStops[1]]],
  prov: [['Punjab', 'Punjab', DDPalette.categorical[0]], ['Sindh', 'Sindh', DDPalette.categorical[1]],
         ['Khyber Pakhtunkhwa', 'Khyber Pakhtunkhwa', DDPalette.categorical[2]],
         ['Balochistan', 'Balochistan', DDPalette.categorical[3]],
         ['Azad Kashmir', 'Azad Kashmir', DDPalette.categorical[4]],
         ['Gilgit-Baltistan', 'Gilgit-Baltistan', DDPalette.categorical[5]]]
};
/* Rs billion for one part in one year, in the rupees chosen. */
function acVal(k, i) {
  const A = window.DD_AGRI_CREDIT, v = A[acView][k][i];
  return v == null ? null : v / 1000 * (acReal ? DDDeflate.factor(A.years[i]) : 1);
}
const acFmt = v => 'Rs ' + num(v, v < 10 ? 1 : 0) + ' bn';
function drawAgriCredit() {
  const A = window.DD_AGRI_CREDIT; if (!A) return nodata('#chAgricredit', 'No farm credit data.');
  const set = AC_SETS[acView];
  d3.selectAll('#acView button').classed('on', function () { return this.dataset.av === acView; });
  d3.selectAll('#acPrice button').classed('on', function () { return (this.dataset.ar === 'real') === acReal; });
  d3.select('#sec-agricredit h2 .unit').text('— disbursed in the fiscal year, '
    + (acReal ? 'billion ' + DDDeflate.unit : 'Rs billion'));
  d3.select('#acKey').html(set.map(([, l, c]) => '<span style="display:inline-flex;align-items:center;font-size:12px;'
    + `margin-right:10px"><span style="width:10px;height:10px;border-radius:2px;background:${c};margin-right:6px"></span>${l}</span>`).join(''));
  const f = frame('#chAgricredit', 0.32, { t: 22, r: 12, b: 28, l: 52 });
  const left = f.m.l, right = f.W - 12;                    // no end labels, so no gutter for them
  const x = d3.scaleBand().domain(A.years).range([left, right]).padding(.22);
  const tot = A.years.map((y, i) => acVal(set[0][0], i) == null ? null : d3.sum(set, s => acVal(s[0], i)));
  const y = d3.scaleLinear().domain([0, d3.max(tot) * 1.04]).nice().range([f.H - f.m.b, f.m.t]);
  const every = Math.ceil(A.years.length * 52 / (right - left)), n = A.years.length;
  f.svg.append('g').attr('transform', `translate(0,${f.H - f.m.b})`).attr('class', 'axis')
    .call(d3.axisBottom(x).tickSizeOuter(0).tickValues(A.years.filter((_, i) => (n - 1 - i) % every === 0)));
  f.svg.append('g').attr('transform', `translate(${left},0)`).attr('class', 'axis')
    .call(d3.axisLeft(y).ticks(6).tickFormat(d => d.toLocaleString()))
    .call(g => g.selectAll('.tick line').clone().attr('x2', right - left).attr('class', 'gl'));
  A.years.forEach((yr, i) => {
    const g = f.svg.append('g');
    if (tot[i] == null) {
      g.append('text').attr('transform', `translate(${x(yr) + x.bandwidth() / 2 + 4},${f.H - f.m.b - 6}) rotate(-90)`)
        .attr('font-size', 11).attr('fill', 'var(--muted)').text('Not published');
    } else {
      let base = 0;
      set.forEach(([k, , c]) => { const v = acVal(k, i), y0 = y(base), y1 = y(base += v);
        g.append('rect').attr('x', x(yr)).attr('width', x.bandwidth()).attr('y', y1).attr('height', Math.max(0, y0 - y1))
          .attr('fill', c).attr('stroke', 'var(--surface)').attr('stroke-width', y0 - y1 > 3 ? 1 : 0); });
      if (i === 0 || i === n - 1) g.append('text').attr('x', x(yr) + x.bandwidth() / 2).attr('y', y(tot[i]) - 6)
        .attr('text-anchor', i ? 'end' : 'start').attr('dx', (i ? .5 : -.5) * x.bandwidth())
        .attr('font-size', 11).attr('font-weight', 700).attr('fill', 'var(--ink)').text(acFmt(tot[i]));
    }
    g.append('rect').attr('x', x(yr) - x.step() * .11).attr('width', x.step()).attr('y', f.m.t)
      .attr('height', f.H - f.m.b - f.m.t).attr('fill', 'transparent')
      .on('mousemove', e => showTip(`<b>${yr}</b><br>` + (tot[i] == null ? 'SBP did not publish this year by district'
        : `<b>Total ${acFmt(tot[i])}</b><br>` + set.slice().reverse().map(([k, l]) =>
          `${l} ${acFmt(acVal(k, i))} (${(100 * acVal(k, i) / tot[i]).toFixed(acVal(k, i) / tot[i] < .01 ? 1 : 0)}%)`).join('<br>')), e))
      .on('mouseleave', hideTip);
  });
}
function acCSV() {
  const A = window.DD_AGRI_CREDIT, set = AC_SETS[acView];
  return ['farm-credit-' + (acView === 'cls' ? 'by-borrower' : 'by-province') + (acReal ? '-real' : ''),
    [['fiscal_year', 'unit', ...set.map(s => s[0].toLowerCase().replace(/[^a-z]+/g, '_'))],
     ...A.years.map((yr, i) => [yr, acReal ? 'bn ' + DDDeflate.unit : 'Rs bn',
       ...set.map(s => { const v = acVal(s[0], i); return v == null ? '' : +v.toFixed(3); })])]];
}
function initAgriCredit() {
  const real = window.DDDeflate && DDDeflate.available;
  d3.selectAll('#acView button').on('click', function () { acView = this.dataset.av; drawAgriCredit(); writeHash(false); });
  d3.selectAll('#acPrice button').on('click', function () { acReal = !!real && this.dataset.ar === 'real';
    drawAgriCredit(); writeHash(false); });
  if (real) d3.select('#acPrice button[data-ar="real"]').text(DDDeflate.label);
  else d3.select('#acPrice').style('display', 'none');
}

/* ---------------- charts: land and resources ---------------- */
function drawMining() {
  chips('mining', drawMining);
  multiLine('mining', '#chMining', { annual: true, zero: false, refLine: 100, refText: '2000-01 = 100',
    fmt: v => num(v, 0), dLbl: d => fyOf(d.slice(0, 4) - 1 + '-07-01'),
    m: { t: 16, r: 120, b: 28, l: 48 } });
}
function drawCropPrices() {
  chips('cropprice', drawCropPrices);
  multiLine('cropprice', '#chCropprice', { fmt: v => 'Rs ' + num(v, 0),
    yFmt: d => d3.format('~s')(d), m: { t: 16, r: 120, b: 28, l: 48 } });
}
function drawEmissions() {
  chips('emissions', drawEmissions);
  multiLine('emissions', '#chEmissions', { annual: true, fmt: v => num(v, 1) + ' Mt',
    dLbl: d => fyOf(d.slice(0, 4) - 1 + '-07-01'), m: { t: 16, r: 150, b: 28, l: 44 } });
}

/* ---------------- boot ---------------- */
function start() {
  if (!window.DD_MONEY || !window.DD_HISTORY) { return setTimeout(start, 30); }
  D = window.DD_MONEY; H = window.DD_HISTORY;
  const R = window.DD_RESOURCES || { series: {}, meta: {} };
  S = Object.assign({}, D.series, H.series, R.series);
  M = D.meta = Object.assign({}, D.meta, H.meta, R.meta);
  buildFySelect(); buildFoot(); initCsv(); wireEmig();
  initTopics();          // last: it triggers the first render via applyStateFromHash()
  let rt;
  window.addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(() => {
    if (MINE.indexOf(window.DDEcon.current()) < 0) return;   // another module's view
    if (TOPIC_DRAWS[topic]) TOPIC_DRAWS[topic]();
    drawKpis();
  }, 150); });
}
if (document.readyState !== 'loading') start();
else document.addEventListener('DOMContentLoaded', start);
