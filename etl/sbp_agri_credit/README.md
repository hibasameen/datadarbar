# SBP district-wise agriculture credit

Source: State Bank of Pakistan, Agricultural Credit Department, "Agriculture Credit Data - District Wise",
`https://archive.sbp.org.pk/acd/district-Detail.asp` (the current sbp.org.pk page lists only five periods).
31 half-yearly releases, July-December 2007 to July-June 2024. Pulled 2026-12-19 through Chrome (SBP's hosts
are not reachable from the sandbox) into `raw_data/sbp_agri_credit_district/` with a sha256 manifest.

## Run
```
python3 etl/sbp_agri_credit/parse_excel.py <raw>/district_detail <raw>/derived   # ten releases, Dec 2017 on
python3 etl/sbp_agri_credit/parse_pdf.py   <raw>/district_detail <raw>/derived   # all 31, needs pdftotext
python3 etl/sbp_agri_credit/build_long.py  <raw>/derived                         # combine + additive checks
python3 etl/places/build_all.py                                                   # tables + the Places group
python3 etl/catalog_merge.py agri_credit
```
`build_long.py` writes `agri_credit_district_long.csv.gz` (217,128 cells) and `checks.csv`. Excel is used where
SBP posted it; PDF text otherwise. The two agree to the PDF's rounding on all ten overlapping releases.

## What to know about the files
- Cumulative within the fiscal year: never add a July-December release to a July-June one.
- Not published by district: July-December 2022, 2022-23, July-December 2023. Nothing after June 2024.
- Three layouts: L4 (2007-08, Dec 2008, Dec 2016), L8 (June 2009 to June 2016, principal and mark-up split),
  L5 (June 2017 on, disbursed and outstanding borrowers counted separately).
- `DWS-Jul-Dec-2021.xlsx` is a province summary posted under the district link; that release is read from its
  PDF. `DWS-Jul-Dec-2017.pdf` prints "July - June, 2017" over December 2017 figures (checked against the Excel).
  SBP's page links the June 2019 PDF twice; the December 2019 PDF exists at `DWS-Jul-Dec-2019.pdf`.
- pdftotext garbles 29 overprinted rows in layout mode; they are read from raw text order (negative source_row).
- SBP's printed Total columns are stale in places; totals are summed from the holding classes.
- Microfinance: one unallocated row per province from 2016-17.
- Khyber Pakhtunkhwa to 2016 has sub-totals for settled districts, FATA and Frontier Regions; "Grand Total"
  there is the provincial total.

## Checks (checks.csv)
- Holding classes, districts = provincial bank total: 2,297 of 2,304 blocks. Failures: Sindh farm Dec 2017
  (five measures, off by 18-30) and KP non-farm Dec 2007 (two, off by under 5).
- Bank total + MFIs = all province: 720 of 720. Provinces = national: 359 of 360 (FY08 farm recovered, 54).
- KP sub-totals = KP total fails in four releases because a sub-total row is garbled, not a district row.
- National disbursement matches SBP's headline: Rs 263 bn in 2010-11, Rs 2,216 bn in 2023-24.

## Reconciliation against SBP's province summaries (`reconcile_summary.py` -> `reconcile_summary.csv`)
SBP posts a one-page province summary beside each district release. Each province row there is compared, holding
class by measure, with that province's total in the district file (bank total plus the MFI row where printed).
- 29 releases have both: **5,945 of 5,948 cells agree.**
- The three that differ are SBP's own: KP farm subsistence disbursement, June 2016 (district file 4,653.9,
  summary 4,652.8); and the national farm "recovered" figure for 2007-08 in two classes, where the district
  file's ALL PAKISTAN row is 54 short of both the summary and the sum of its own provinces.
- No summary to check against for December 2012 (SBP's link serves the June 2012 summary again) or December
  2015 (the link serves the district file). July-December 2022 has a summary but no district release.
- Where the district file's own total row is garbled (104 cells), the comparison uses the sum of its districts
  or provinces; `compared_with` says which.

## How SBP assigns a loan to a district: not documented
- ACD Circular No. 2 of 15 June 2007 set up the ten returns (statements 3 and 4 are the half-yearly district
  ones); Circular No. 3 of 2007 amended dates and footnotes. Neither gives a rule for the district.
- The return forms (`archive.sbp.org.pk/Regulatory_Returns/Departments/ACD/3-ACD.xlsx`, `4-ACD.xlsx`) are one
  statement per bank, signed by its agri divisional head. Their only notes: borrowers are those of
  disbursements only, and outstanding is as on the last working day.
- So the assignment is each bank's. The figures rule out land location (Islamabad: Rs 34 bn of farm credit to
  250 borrowers in 2023-24). Lending office or borrower's registered address fit; which is not stated anywhere
  found. Only SBP's Agricultural Credit & Financial Inclusion Department could settle it.
