# Search discovery

python3 scripts/build_seo.py builds 19 initial district profiles and 14 documented dataset pages, plus their hubs, standalone About/Methodology pages, canonical metadata, robots.txt and sitemap.xml. python3 scripts/check_seo.py checks rendered metadata, structured data and downloadable links. Both run in the deployment workflow.

Profiles draw directly from app/data/districts.json and preserve 2023 district units, age groups and missing values. The initial set has population/literacy coverage and no explicit boundary-change flag; the absence of a flag is not an independent boundary audit. CSVs are generated from the same records. Dataset pages read warehouse catalog definitions and point to existing Parquet files. Full About/Methodology content is extracted from the maintained modal source; unsupported JavaScript interpolation fails the build.

The generated HTML/CSVs are committed for inspection and direct static serving. Regenerate after updating source data. Do not edit generated pages by hand. Analytics runs only on atlas.adaad.org and still labels engagement events separately from page views.

After publication, submit https://atlas.adaad.org/sitemap.xml in Search Console. Inspect a district and a dataset URL. Track non-brand query impressions/clicks, organic landing pages and downloads. Evaluate page visits separately from GoatCounter events; legacy referrals remain in historical reports.

## Network timing events

`app/assets/js/analytics.js` sends a GoatCounter event when a first-hand page load on atlas.adaad.org is slow. Ordinary loads send nothing:

- `net-dns-slow | very-slow`: the name lookup for this host took 1 to 3 s, or 3 s or more.
- `net-wait-3-8s | over-8s`: navigation start to the first byte of the page.

Until this change (27 December 2026) every load was sent, with the extra buckets `net-dns-cached | fast | ok` and `net-wait-under-1s | 1-3s`. Those stay in the history but no longer grow. The slow buckets keep the same limits, so their counts are comparable across the change. Loads measured are no longer counted, so page views are only a rough base for a share. Reloads and back/forward restores are left out. Two limits: a load whose lookup times out never runs the script, so outright failures are not counted, and time spent before a redirect from another host (the old darbar.adaad.org address) is hidden by the browser.

## Reports and explorers

Two kinds of page. A **report** is for reading: one subject (`/reports/<slug>/`) or one district (`/districts/<slug>/`), a fixed set of figures with sources. An **explorer** is for working: Places, Economy and State, where the reader chooses the indicator, years and filters. The homepage cards open explorers only. Reports have their own index at `/reports/`, reached from the header and one bar under the cards. Each report links to its explorer. A chart that needs more than a place to choose belongs in an explorer.

## Subject reports

`scripts/build_topics.py` (run by `build_seo.py`) writes one page under `/reports/` for each of 16 subjects. Education holds what was the literacy report; `/reports/literacy/` sends readers on to it (`MOVED`). A long report can be split into headed `sections`. Economy's topics share one URL and differ only by `#`, which search engines ignore, so general searches had no page to land on.

- `scripts/topic_data.py` holds one function per topic, which reads the warehouse and returns the sentence, headline figures, charts, map, tables and notes. Nothing is typed in.
- `app/assets/js/topics.js` draws the charts and handles the district picker and the map. `?d=<district>` opens a page on a district. Every series is also a table in the HTML.
- `districts.json` beside each page holds its district figures and is fetched on the first pick.
- No district view: GDP, trade, inflation, the rupee, and tax are only published nationally. Crime has one for Khyber Pakhtunkhwa alone. Power shows the supplying company's figure, and says so.
- Health: district figures are each province's latest MICS round, so they span 2016-17 to 2020-21, and Islamabad comes from the 2017-18 DHS. The country and province averages weight districts by children under five in the 2023 census; they land within a point of the published Punjab and Sindh figures.
- Left out on purpose: distance to school in Punjab (school positions too approximate), child vaccination by district (samples too small), change in work between the 2017 and 2023 censuses (different questions), and Labour Force Survey 2020-21 figures (wrong columns until `fix/labour-figures` is merged).

To add one: write the function, add it to `TOPICS`, give it a headline figure in `topic_data.head`, then run `build_landing.py`, `etl/apply_shell.py` and `build_seo.py`. `tests/test_topics.py` checks the pages.

Baseline, Search Console, 1 October to 30 December 2026, adaad.org property, queries pairing Pakistan with data, statistics, portal, dashboard or atlas: 266 impressions, 0 clicks, average position 60.4. "open data pakistan" 11.5, "pakistan database" 29.7, "data pakistan" 41.8, "pakistan gdp historical data" 64.7.
