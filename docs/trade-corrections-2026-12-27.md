# Trade table corrections, 27 December 2026

`trade_hs8` had four parser errors. This patch corrects them from the PBS files and rebuilds the trade charts from the corrected table.

## The errors

- **LNG total (2021-22 and 2023-24 imports).** In the PDF, the unit touches the quantity (`MMBTU53,837,660`). The parser used the next country line as the total. The LNG totals are Rs 898.8 bn and Rs 1,114.5 bn. The table had Rs 15.6 bn and Rs 15.1 bn.
- **Products stored as countries (2022-23 imports).** In 30 lines, the HS code touches a product name that starts with a digit (`870431403-WHEELER`). The parser stored each product as a country of the code before it.
- **Re-imports and re-exports (2015-16 to 2020-21).** Each PBS text file has a second section for them. The table had both sections as plain imports or exports. They now have the directions `re-import` and `re-export`. The total line of that section, which the table had as a country, is removed.
- **Joined columns (4 lines).** In the PBS files for apples (2016-17) and LPG (2017-18), the June value and the full-year quantity are one number, so the values moved one column.

The patch also removes 5,750 rows with a line of dashes as the country and no values.

## The evidence

`etl/trade_corrections/2026-12-27.json` has the reviewed rows, the PBS grand totals, and the file names and SHA-256 hashes. `etl/trade_corrections/reflows.parquet` has each row of the second sections, with its line number in the PBS file. To make both files again from the PBS files, run `etl/trade_corrections/extract_sources.py`.

The build stops if a year differs from the PBS grand total by more than Rs 20 million, or if a commodity total differs from its country rows by more than Rs 1 million. PBS rounds each line to a thousand rupees. The largest difference is Rs 0.3 million.

## Rebuild

```sh
python3 etl/build_web_warehouse.py --only trade_hs8
python3 etl/economy/build_trade_detail_payload.py
python3 etl/build_provenance.py --app app --out app/data/provenance.js
python3 etl/apply_shell.py
python3 scripts/build_seo.py
python3 scripts/check_seo.py
python3 -m unittest tests.test_trade_corrections
```

A full build applies the same corrections to the source table. A second run makes no changes.

## Not corrected

Imports for 2020-21 to 2024-25 are from before the PBS revision of August 2026. They are 1.3 to 9.5 per cent below the Trade Pulse totals.
