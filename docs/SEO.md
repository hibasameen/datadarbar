# Search discovery

python3 scripts/build_seo.py builds 19 initial district profiles and 14 documented dataset pages, plus their hubs, standalone About/Methodology pages, canonical metadata, robots.txt and sitemap.xml. python3 scripts/check_seo.py checks rendered metadata, structured data and downloadable links. Both run in the deployment workflow.

Profiles draw directly from app/data/districts.json and preserve 2023 district units, age groups and missing values. The initial set has population/literacy coverage and no explicit boundary-change flag; the absence of a flag is not an independent boundary audit. CSVs are generated from the same records. Dataset pages read warehouse catalog definitions and point to existing Parquet files. Full About/Methodology content is extracted from the maintained modal source; unsupported JavaScript interpolation fails the build.

The generated HTML/CSVs are committed for inspection and direct static serving. Regenerate after updating source data. Do not edit generated pages by hand. Analytics runs only on atlas.adaad.org and still labels engagement events separately from page views.

After publication, submit https://atlas.adaad.org/sitemap.xml in Search Console. Inspect a district and a dataset URL. Track non-brand query impressions/clicks, organic landing pages and downloads. Evaluate page visits separately from GoatCounter events; legacy referrals remain in historical reports.

## Network timing events

`app/assets/js/analytics.js` sends two bucketed GoatCounter events per first-hand page load on atlas.adaad.org:

- `net-dns-cached | fast | ok | slow | very-slow`: the name lookup for this host (0 ms, under 300 ms, under 1 s, under 3 s, 3 s or more).
- `net-wait-under-1s | 1-3s | 3-8s | over-8s`: navigation start to the first byte of the page.

Within each kind the buckets add up to the loads measured, so a bucket's share is its count over the sum for that kind. Reloads and back/forward restores are left out. Two limits: a load whose lookup times out never runs the script, so outright failures are not counted, and time spent before a redirect from another host (the old darbar.adaad.org address) is hidden by the browser.
