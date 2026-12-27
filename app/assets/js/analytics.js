/* Pakistan Data Atlas — GoatCounter analytics (cookieless, no consent banner needed).
   Self-contained: loads on every page next to shell.js (etl/apply_shell.py
   puts it there; build_seo.py and build_catalogue.py on generated pages).
   Auto-counts a pageview on load; adds a few lightweight engagement events.
   GoatCounter skips localhost / file:// automatically, so local dev is not counted. */
(function () {
  // Exclude local previews, staging and old hosts from production reporting.
  if (location.hostname !== 'atlas.adaad.org') return;
  // Pageviews go through the first-party relay at s.adaad.org, which forwards
  // them to GoatCounter's count API with the visitor's IP and User-Agent.
  // Tracker blocklists match gc.zgo.at and goatcounter.com, so the counter
  // script is served from here (assets/js/tally.js, a copy of count.js) and
  // the beacon never leaves adaad.org. Relay source: Adaad/site/analytics-relay.
  var ENDPOINT = 'https://s.adaad.org/v/d';

  // Config object must exist before the counter script loads.
  window.goatcounter = window.goatcounter || {};
  window.goatcounter.endpoint = ENDPOINT;

  var s = document.createElement('script');
  s.async = true;
  s.src = '/assets/js/tally.js';
  (document.head || document.body).appendChild(s);

  // Which product page are we on? (index|map|trade|finance|poverty)
  function pageSlug() {
    var f = (location.pathname.replace(/\/$/, '').split('/').pop() || 'index.html').replace(/\.html?$/, '');
    return f || 'index';
  }

  // Send a custom event (no-op until count.js has loaded).
  function ev(name, title) {
    if (window.goatcounter && typeof window.goatcounter.count === 'function') {
      window.goatcounter.count({ path: name, title: title || name, event: true });
    }
  }

  var page = pageSlug();

  // Delegated click tracking — robust to per-page markup differences.
  document.addEventListener('click', function (e) {
    var t = e.target;
    if (!t || !t.closest) return;

    // Landing-page product cards → open-<product>
    var card = t.closest('.pcard');
    if (card && card.getAttribute('href')) {
      var dest = card.getAttribute('href').replace(/\/$/, '').replace(/\.html?$/, '').replace(/^.*\//, '') || 'index';
      ev('open-' + dest, 'Open ' + dest);
      return;
    }

    // CSV exports: .csvbtn (trade/finance), #downloadData (map), or any download link
    if (t.closest('.csvbtn') || t.closest('#downloadData') || t.closest('a[download]')) {
      ev('csv-' + page, 'CSV export — ' + page);
      return;
    }

    // Connector page: which assistant's install step was used.
    //   connect-<claude|chatgpt|codex|link|ask>-open   a button that opens the assistant
    //   connect-<...>-copy                             a Copy button (address or command)
    // The section is the nearest heading above the control. A click shows
    // intent, not a finished install; the server's own totals are at
    // mcp.adaad.org/stats.
    if (page === 'connect') {
      var ctl = t.closest('[data-copy-prev]') || t.closest('a.dd-about-link[href^="http"]');
      if (ctl) {
        var sec = '', el = ctl;
        while (el && el.parentNode && !(el.parentNode.classList && el.parentNode.classList.contains('method-content'))) el = el.parentNode;
        for (; el; el = el.previousElementSibling) {
          if (el.tagName === 'H2' && el.id) { sec = el.id; break; }
        }
        if (sec) {
          var kind = ctl.hasAttribute('data-copy-prev') ? 'copy' : 'open';
          ev('connect-' + sec + '-' + kind, 'Connector — ' + sec + ' ' + kind);
        }
        return;
      }
    }

    // Per-chart share buttons (trade/finance)
    if (t.closest('.sharebtn')) {
      ev('share-' + page, 'Share — ' + page);
      return;
    }
  }, true);

  // Network timing — slow loads only, so the dashboard is not filled with
  // ordinary ones. A normal page load sends nothing:
  //   net-dns-<slow|very-slow>    name lookup for this host: 1-3s, 3s or more
  //   net-wait-<3-8s|over-8s>     navigation start to first byte
  // There is no count of the loads measured. Page views are only a rough
  // base for a share, since reloads and restores are left out here.
  // Only loads that succeed are seen: a lookup that times out never runs
  // this script. Time spent before a redirect from another host (the old
  // darbar.adaad.org address) is hidden by the browser, so it is not in
  // either figure. No identifiers are read or stored.
  function netBuckets() {
    if (!window.performance || !performance.getEntriesByType) return null;
    var n = performance.getEntriesByType('navigation')[0];
    // Reloads and back/forward restores reuse connections and say little
    // about the network; count first-hand navigations only.
    if (!n || n.type !== 'navigate' || !(n.responseStart > 0)) return null;
    var dns = n.domainLookupEnd - n.domainLookupStart;
    var wait = n.responseStart - n.startTime;
    return {
      dns: dns < 1000 ? null : dns < 3000 ? 'slow' : 'very-slow',
      wait: wait < 3000 ? null : wait < 8000 ? '3-8s' : 'over-8s'
    };
  }

  function sendNetTiming() {
    var b = netBuckets();
    if (!b || (!b.dns && !b.wait)) return;
    var tries = 0;
    // tally.js loads async; wait for it, then give up quietly.
    (function attempt() {
      if (window.goatcounter && typeof window.goatcounter.count === 'function') {
        if (b.dns) ev('net-dns-' + b.dns, 'Name lookup — ' + b.dns);
        if (b.wait) ev('net-wait-' + b.wait, 'Wait for first byte — ' + b.wait);
      } else if (++tries < 20) {
        setTimeout(attempt, 500);
      }
    })();
  }

  if (document.readyState === 'complete') sendNetTiming();
  else window.addEventListener('load', sendNetTiming);
})();
