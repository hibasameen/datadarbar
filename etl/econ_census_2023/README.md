# Economic Census 2023: district tables

`build.py` reads PBS's Excel workbooks in `raw_data/pbs/Economic Census/` (outside the repo) and writes three
tables to `app/data/warehouse/`:

| Table | Rows | From |
|---|---|---|
| `econ_census_2023_district` | 135 | the printed total of each of PBS's four tables, side by side |
| `econ_census_2023_psic` | 2,746 | Table 1 (establishments, workforce) joined to Table 3 (size) on the PSIC code |
| `econ_census_2023_unit_type` | 2,835 | Table 2 joined to Table 4 on PBS's unit-type code |

    python3 etl/econ_census_2023/build.py
    python3 etl/catalog_merge.py econ_census_2023
    python3 scripts/build_seo.py

## The source
Fifteen workbooks, one block per district: Tables 1 to 4 for Punjab (36 districts), Sindh (30) and
Balochistan (34), and Tables 1, 2 and 4 for Khyber Pakhtunkhwa (35). KP's Table 3 is not among the files.
Islamabad, Azad Jammu & Kashmir and Gilgit-Baltistan have no workbook. District names are spelled several
ways between tables (ZOHB, GAWADAR, JHUNG, SAWAT, MIRPUR ...); `ALIAS` maps them to the PBS 2023 names and
the build stops on a name it cannot place.

## What is read rather than copied
- Sanghar's block in Sindh Table 2 has no header row; the previous header applies.
- Khairpur's Table 3 labels sit one row out of step with their PSIC codes for nine sections. The code is
  followed: it reproduces Table 1 (wholesale and retail 31,477 = 31,026 + 451).
- Lahore's Table 3 has a row with no label (2,687 and 620) and a row labelled "others" with code 99. The
  first is read as Others and the second as section U; both then equal Table 1 (3,307 and 2).
Each such row carries a `note` in `econ_census_2023_psic`.

## Checks (2026-12-19)
- Every block's rows add to PBS's printed total, in all 15 workbooks.
- 7,056,787 establishments and a workforce of 24,722,607 across the four provinces.
- The four tables agree on the district totals in 116 of 135 districts. The other 19 differ by at most 17
  establishments and 610 workers; province totals agree across tables.
- Table 1 and Table 3 agree in 1,869 of the 1,870 district-section rows both print; Tables 2 and 4 differ in
  14 of 2,788.

## Against PBS's national tables (2026-12-20)
- Province totals of establishments and workforce equal PBS's national Table 7 in all four provinces, and the
  size split equals Table 9. Pakistan's 7,142,941 and 25,344,121 are these four plus Islamabad (86,154 and
  621,514), which has no district workbook.
- Punjab by PSIC section equals PBS's Table 2 in every row, workforce included.
- Jails (unit-type code 5) have a row in Table 7 (168 establishments, 26,253 workers in the four provinces) and
  none in the district workbooks. The district "Others" exceeds Table 7's by the jail figures, exactly in Punjab
  and Balochistan and to within 2 establishments and 610 workers in Sindh and Khyber Pakhtunkhwa, so jails sit
  in "Others" and cannot be split out by district.
- Two places where PBS's province table and district workbooks differ: Table 7 has 17 more old homes and 17
  fewer retail shops in Balochistan, and 2 fewer Shop Production and 2 more Others-plus-jails in Sindh.
- An independent re-read of the 15 workbooks reproduces all 505 district blocks.

## The map
The `econCensus` group in Places (built by `load_economic_census` in `etl/build_dataset.py`) reads Table 1 from
the same workbooks and carries the same totals, "Others" included: Attock is 68,514 in both. Its sector shares
are of that total, and "Others" sits in none of the named sectors, so the five shares add to slightly under 100.
Until 2026-12-19 the map left "Others" out and showed no workforce for Kalat, Kohistan and Panjgur, where one
cell is blank. `etl/rebuild_economic_census.py` refreshes the map's figures and stops if the national totals
differ from `econ_census_2023_district`.
