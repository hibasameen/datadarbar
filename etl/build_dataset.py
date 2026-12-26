"""
Build a unified district-level JSON dataset from all available PBS sources:
  - Census 2017 & 2023 (Tables 1, 5, 12, 13, 14, 15, 16)
  - PSLM 2019-20 microdata (education, employment, housing, WASH, ICT)
  - Economic Census (establishments & workforce by industry)
  - LFS 2020-21 microdata (labour force, employment, industry)

Normalises district names, aggregates multi-district units (Karachi 7,
Kohistan 3, Chitral 2), computes diffs, and outputs a single JSON for
the web app.

Run:  python build_dataset.py
Output: ../app/data/districts.json
"""

import csv, json, os, re, subprocess, sys
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
PBS  = HERE.parent.parent / "PBS data"
OUT  = HERE.parent / "app" / "data" / "districts.json"
# The pages read this inlined copy in preference to districts.json (it is what
# lets the site run from file://), so both are written on every build.
INLINE_OUT = HERE.parent / "app" / "data" / "census_data.js"

# ── helpers ──────────────────────────────────────────────────────────────────

def norm(s):
    """Normalise a district name for matching."""
    s = (s or "").strip()
    s = re.sub(r"\(.*?\)", "", s)          # drop parenthetical
    s = re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()
    return s

def to_num(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return v
    v = str(v).strip().replace(",", "")
    if v in ("", "-", "NA", "N/A", "…", ".."):
        return None
    try:
        return float(v)
    except ValueError:
        return None

def read_csv(path):
    """Read a CSV and return list of dicts. Handles leading blank lines."""
    with open(path, newline="", encoding="utf-8-sig") as f:
        # Skip leading blank lines before the header
        lines = f.readlines()
    clean = [l for l in lines if l.strip()]
    import io
    return list(csv.DictReader(io.StringIO("".join(clean))))


def accumulate(out, key, vals):
    """Add vals into out[key], summing numeric fields when key already exists.

    This handles Karachi (7 sub-districts), Kohistan (3), and Chitral (2)
    where multiple CSV rows map to the same GeoJSON polygon.
    For count fields: sum.  For rate/derived fields: they will be recomputed
    after accumulation by each loader's post-processing step.
    """
    if key not in out:
        out[key] = dict(vals)
        return
    existing = out[key]
    for k, v in vals.items():
        if v is None:
            continue
        if existing.get(k) is None:
            existing[k] = v
        elif isinstance(v, (int, float)) and isinstance(existing[k], (int, float)):
            existing[k] += v
        # else: keep first (for non-numeric)

# ── District name crosswalk ──────────────────────────────────────────────────
# Maps normalised CSV names → normalised GeoJSON names where they differ.
# Built manually by comparing the two name lists.
CROSSWALK = {
    "bajaur":                  "bajaur agency",
    "chagai":                  "chaghi",
    # FR districts merged into parent settled districts (post-25th Amendment)
    "fr peshawar":             "peshawar",
    "fr kohat":                "kohat",
    "fr bannu":                "bannu",
    "fr lakki marwat":         "lakki marwat",
    "fr di khan":              "dera ismail khan",
    "fr dikhan":               "dera ismail khan",
    "fr tank":                 "tank",
    "kambar shahdad kot":      "kambar shahdadkot",
    "kashmor":                 "kashmore",
    "khyber":                  "khyber agency",
    "kurram":                  "kurram agency",
    "malakand protected area": "malakand",
    "mirpur khas":             "mirpurkhas",
    "mohmand":                 "mohmand agency",
    "musakhel":                "musakhail",
    "naushahro feroze":        "naushehro feroze",
    "north waziristan":        "north waziristan agency",
    "orakzai":                 "orakzai agency",
    "south waziristan":        "south waziristan agency",
    "sujawal":                 "sajawal",
    "tando allahyar":          "tando allah yar",
    "torghar":                 "tor ghar",
    "umer kot":                "umerkot",
    "bhakhar":                 "bhakkar",
    # Karachi's 7 districts are now separate GeoJSON polygons (split Aug 2026).
    # Sub-district census/EC rows pass through to their own keys; only spelling
    # variants are normalised below (see "kemari", "karachi malir").
    # Additional name variants
    "tando ahyar":             "tando allah yar",
    "washuk district washuk":  "washuk",
    "hafizabad district hafizabad": "hafizabad",
    "buner district buner":    "buner",
    "kolai palas kohistan":    "kohistan",
    "lower kohistan":          "kohistan",
    "upper kohistan":          "kohistan",
    "lower chitral":           "chitral",
    "upper chitral":           "chitral",
    # Qilla / Killa variants
    "qilla abdullah":          "killa abdullah",
    "qilla saifullah":         "killa saifullah",
    # Lehri — new district carved from Sibi, merged back into Sibi polygon
    "lehri sub division":      "sibi",
    "lehri":                   "sibi",
    # Economic Census / LFS spelling variants
    "abbotabad":               "abbottabad",
    "batgram":                 "batagram",
    "battagram":               "batagram",
    "gawadar":                 "gwadar",
    "jehlum":                  "jhelum",
    "jhung":                   "jhang",
    "north wazirstan":         "north waziristan agency",
    "south wazirstan":         "south waziristan agency",
    "nowshehra":               "nowshera",
    "sawabi":                  "swabi",
    "sawat":                   "swat",
    "sohbatour":               "sohbatpur",
    "surab":                   "kalat",   # sub-district of Kalat
    "zohb":                    "zhob",
    "duki":                    "loralai",  # sub-district of Loralai
    "chaman":                  "killa abdullah",  # part of Killa Abdullah district
    "shaheed sikandar abad":   "sherani",
    # LFS 2024-25 S4C16 label variants
    "bahwalnagar":             "bahawalnagar",
    "d i khan":                "dera ismail khan",
    "der ghazi khan":          "dera ghazi khan",
    "kachhi bolan":            "kachhi",
    "kambar shahadad kot":     "kambar shahdadkot",
    "kech turbat":             "kech",
    "tando muhammad khan":     "tando muhammad khan",
    "south baziristan":        "south waziristan agency",
    "kemari":                  "keamari",
    # PDHS 2017-18 district-label variants (GB/AJK + spellings)
    "astore":                  "astor",
    "diamer":                  "diamir",
    "ghanche":                 "ghanchi",
    "hattian bala":            "hattian",
    "hunza":                   "hunza nagar",
    "nagar":                   "hunza nagar",
    "jafarabad":               "jaffarabad",
    "karachi malir":           "malir",
    "kharmang":                "skardu",
    "shigar":                  "skardu",
    "naushahro firoze":        "naushehro feroze",
    "sudhonti":                "sudhnutti",
}

# GeoJSON keys that receive multiple CSV rows (need aggregation, not overwrite)
_MERGED_DISTRICTS = {"kohistan", "chitral", "killa abdullah", "kalat", "loralai",
                      "peshawar", "kohat", "bannu", "lakki marwat", "dera ismail khan", "tank", "sibi",
                      "chaghi", "nushki"}  # chaghi/nushki may appear under both div 41 & 47 (Rakhshan)

# Names to skip entirely (not real district entries)
SKIP_NAMES = {
    "table", "table 12 balochistan districts csv", "table 12 islamabad csv",
    "table 12 kp districts csv", "table 12 punjab districts csv",
    "table 12 sindh districts csv", "tribal area adj", "tribal area adj bannu",
    "tribal area adj dera ismail khan", "tribal area adj kohat",
    "tribal area adj peshawar", "tribal area adj tank",
}

def apply_crosswalk(key):
    """Map a normalised CSV district name to its GeoJSON equivalent. Returns None for skip names."""
    if key in SKIP_NAMES:
        return None
    return CROSSWALK.get(key, key)

# ── GeoJSON district name index ──────────────────────────────────────────────

def load_geojson_names():
    """Return dict: normalised_name -> display_name from the GeoJSON."""
    gj_path = HERE.parent.parent / "web" / "pakistan_districts_province_boundries.geojson"
    if not gj_path.exists():
        # try alternate location
        gj_path = HERE.parent / "app" / "data" / "pakistan_districts_province_boundries.geojson"
    with open(gj_path) as f:
        gj = json.load(f)
    import merged_districts
    index = {}
    for feat in gj["features"]:
        p = feat["properties"]
        name = p.get("districts") or p.get("district_agency") or ""
        province = p.get("province_territory", "")
        key = norm(name)
        name, province = merged_districts.current(key, name, province)
        index[key] = {"display": name, "province": province}
    return index

# ── Survey adjustment helpers ────────────────────────────────────────────────
# Minimum sample-size threshold and post-stratification to census totals.

MIN_SAMPLE_SIZE = 30  # suppress district estimates with fewer observations

def _load_census_pop(tables_so_far):
    """Extract 2023 census population by sex for post-stratification.

    Returns: { norm_district: { 'pop_total': N, 'pop_male': N, 'pop_female': N } }
    Pulls from data already loaded by Table 1 (2023).
    """
    pop = {}
    for dk, vals in tables_so_far.items():
        total = vals.get("t1_2023_pop_total")
        male = vals.get("t1_2023_pop_male")
        female = vals.get("t1_2023_pop_female")
        if total and male and female:
            pop[dk] = {"pop_total": total, "pop_male": male, "pop_female": female}
    return pop


def _poststratify_sex(grp, weight_col, sex_col, census_male, census_female):
    """Compute sex-ratio post-stratification adjustment factors.

    Reweights survey observations so that the weighted male/female totals in
    this district match the 2023 census male/female population counts.

    Returns a Series of adjusted weights (same index as grp).
    """
    import pandas as pd

    w = grp[weight_col].copy()
    sex = grp[sex_col]

    w_male = w[sex == 1].sum()
    w_female = w[sex == 2].sum()
    w_total = w_male + w_female

    if w_total <= 0 or w_male <= 0 or w_female <= 0:
        return w  # can't adjust, return original weights

    census_total = census_male + census_female
    # Survey sex proportions vs census sex proportions
    adj_male = (census_male / census_total) / (w_male / w_total)
    adj_female = (census_female / census_total) / (w_female / w_total)

    adj = pd.Series(1.0, index=grp.index)
    adj[sex == 1] = adj_male
    adj[sex == 2] = adj_female
    # For transgender/other (very rare in LFS), keep original weight
    return w * adj


def _suppress_low_n(out, prefix, n_obs, threshold=MIN_SAMPLE_SIZE):
    """For a district output dict, set all indicators to None if n < threshold.

    Always stores the observation count and a low_n flag.
    """
    out[f"{prefix}n_obs"] = n_obs
    if n_obs < threshold:
        out[f"{prefix}low_n"] = True
        # Null out all indicators (keep n_obs and low_n)
        for k in list(out.keys()):
            if k.startswith(prefix) and k not in (f"{prefix}n_obs", f"{prefix}low_n"):
                out[k] = None
    else:
        out[f"{prefix}low_n"] = False


# ── Table loaders ────────────────────────────────────────────────────────────
# Each returns: { norm_district: { indicator: value, ... } }

def load_table1(path, year):
    """Table 1: area, population, density, urbanisation, household size, growth."""
    prefix = f"t1_{year}_"
    rows = read_csv(path)
    out = {}
    # Track sub-district data for merged districts so we can recompute averages
    # _hh_wtd[key] = sum(pop_i * hh_size_i),  _prev_pop[key] = sum(prev_census_pop_i)
    _hh_wtd = {}
    _prev_pop = {}
    for r in rows:
        key = apply_crosswalk(norm(r.get("district", "")))
        if not key:
            continue
        pop = to_num(r.get("population_all") or r.get("population_2023") or r.get("population_2017"))
        hh = to_num(r.get("avg_household_size"))
        prev = to_num(r.get("population_1998") or r.get("population_2017"))

        # Accumulate weighted HH size numerator for merged districts
        if pop and hh:
            _hh_wtd[key] = _hh_wtd.get(key, 0) + pop * hh
        if prev:
            _prev_pop[key] = _prev_pop.get(key, 0) + prev

        vals = {
            f"{prefix}area_sq_km":           to_num(r.get("area_sq_km")),
            f"{prefix}pop_total":            pop,
            f"{prefix}pop_male":             to_num(r.get("population_male")),
            f"{prefix}pop_female":           to_num(r.get("population_female")),
            f"{prefix}pop_transgender":      to_num(r.get("population_transgender")),
            # Rate fields — stored per-row, will be recomputed for merged districts
            f"{prefix}avg_household_size":   round(hh, 2) if hh is not None else None,
            f"{prefix}annual_growth_rate":   round(v, 2) if (v := to_num(r.get("annual_growth_rate"))) is not None else None,
            f"{prefix}urban_proportion":     round(v, 2) if (v := to_num(r.get("urban_proportion"))) is not None else None,
        }
        accumulate(out, key, vals)

    # Determine intercensal period for growth rate
    # 2023 data: 6 years from 2017; 2017 data: 19 years from 1998
    intercensal_years = 6 if year == "2023" else 19

    # Recompute derived fields from summed counts
    for key, d in out.items():
        pop = d.get(f"{prefix}pop_total")
        male = d.get(f"{prefix}pop_male")
        female = d.get(f"{prefix}pop_female")
        area = d.get(f"{prefix}area_sq_km")
        d[f"{prefix}sex_ratio"] = round(male / female * 100, 2) if female and male else None
        d[f"{prefix}density_per_sq_km"] = round(pop / area, 2) if area and pop else None
        if key in _MERGED_DISTRICTS:
            d[f"{prefix}urban_proportion"] = None  # recomputed from T5
            # Recompute avg HH size as pop-weighted average across sub-districts
            wtd = _hh_wtd.get(key)
            d[f"{prefix}avg_household_size"] = round(wtd / pop, 2) if wtd and pop else None
            # Recompute compound annual growth rate from merged totals
            prev = _prev_pop.get(key)
            if prev and pop and prev > 0 and intercensal_years > 0:
                d[f"{prefix}annual_growth_rate"] = round(
                    ((pop / prev) ** (1 / intercensal_years) - 1) * 100, 2)
            else:
                d[f"{prefix}annual_growth_rate"] = None
    return out

def load_table5(path, year):
    """Table 5: population by urban/rural."""
    prefix = f"t5_{year}_"
    rows = read_csv(path)
    out = {}
    for r in rows:
        key = apply_crosswalk(norm(r.get("district", "")))
        if not key:
            continue
        vals = {
            f"{prefix}total_all":       to_num(r.get("total_all_sexes")),
            f"{prefix}total_male":      to_num(r.get("total_male")),
            f"{prefix}total_female":    to_num(r.get("total_female")),
            f"{prefix}rural_all":       to_num(r.get("rural_all_sexes")),
            f"{prefix}rural_male":      to_num(r.get("rural_male")),
            f"{prefix}rural_female":    to_num(r.get("rural_female")),
            f"{prefix}urban_all":       to_num(r.get("urban_all_sexes")),
            f"{prefix}urban_male":      to_num(r.get("urban_male")),
            f"{prefix}urban_female":    to_num(r.get("urban_female")),
        }
        accumulate(out, key, vals)
    return out

def load_table12_2017(path):
    """Table 12 (2017): literacy rates."""
    prefix = "t12_2017_"
    rows = read_csv(path)
    out = {}
    for r in rows:
        key = apply_crosswalk(norm(r.get("district", "")))
        if not key:
            continue
        vals = {
            f"{prefix}literate_all":          to_num(r.get("literate_all")),
            f"{prefix}illiterate_all":        to_num(r.get("illiterate_all")),
            f"{prefix}pop_all":               to_num(r.get("population_all")),
            f"{prefix}literate_male":         to_num(r.get("literate_male")),
            f"{prefix}pop_male":              to_num(r.get("population_male")),
            f"{prefix}literate_female":       to_num(r.get("literate_female")),
            f"{prefix}pop_female":            to_num(r.get("population_female")),
        }
        accumulate(out, key, vals)

    # Recompute rates from summed counts
    for key, d in out.items():
        pop = d.get(f"{prefix}pop_all")
        lit = d.get(f"{prefix}literate_all")
        d[f"{prefix}literacy_ratio_all"] = round(lit / pop * 100, 2) if pop and lit is not None else None
        pop_m = d.get(f"{prefix}pop_male")
        lit_m = d.get(f"{prefix}literate_male")
        d[f"{prefix}literacy_ratio_male"] = round(lit_m / pop_m * 100, 2) if pop_m and lit_m is not None else None
        pop_f = d.get(f"{prefix}pop_female")
        lit_f = d.get(f"{prefix}literate_female")
        d[f"{prefix}literacy_ratio_female"] = round(lit_f / pop_f * 100, 2) if pop_f and lit_f is not None else None
        # Clean up intermediate fields
        for k in [f"{prefix}pop_all", f"{prefix}literate_male", f"{prefix}pop_male",
                   f"{prefix}literate_female", f"{prefix}pop_female"]:
            d.pop(k, None)
    return out

def load_table12_2023(path):
    """Table 12 (2023): long-format with tehsil-level data nested under DISTRICT header rows.
    We aggregate literacy data from the first sub-row after each DISTRICT row that contains
    'literacy ratio' or 'literate'/'illiterate' data."""
    prefix = "t12_2023_"
    rows = read_csv(path)
    # First pass: collect per raw-district data (before crosswalk merges)
    raw_out = {}  # raw_district_name -> {indicators}
    current_district_raw = None
    current_district_key = None

    for r in rows:
        indicator = (r.get("indicator") or "").strip()
        indicator_lower = indicator.lower()

        # Detect district header rows (e.g. "ABBOTTABAD DISTRICT", "MALAKAND PROTECTED AREA")
        if "DISTRICT" in indicator or "PROTECTED AREA" in indicator:
            name = re.sub(r"\s+(DISTRICT|PROTECTED AREA)\s*$", "", indicator, flags=re.I).strip()
            current_district_key = apply_crosswalk(norm(name))
            current_district_raw = norm(name)
            if current_district_raw and current_district_raw not in raw_out:
                raw_out[current_district_raw] = {"_key": current_district_key}
            continue

        if not current_district_raw or not current_district_key:
            continue

        d = raw_out.get(current_district_raw, {})

        # Look for literacy % row — only keep the FIRST occurrence per raw district
        if indicator_lower in ("literate %", "literacy ratio", "literacy rate", "literacy %"):
            if f"{prefix}literacy_ratio_all" not in d:
                v_all = to_num(r.get("total_all_sexes"))
                v_m = to_num(r.get("male"))
                v_f = to_num(r.get("female"))
                d[f"{prefix}literacy_ratio_all"]    = round(v_all, 2) if v_all is not None else None
                d[f"{prefix}literacy_ratio_male"]   = round(v_m, 2) if v_m is not None else None
                d[f"{prefix}literacy_ratio_female"] = round(v_f, 2) if v_f is not None else None
        elif indicator_lower.startswith("literate") and ">=" in indicator_lower:
            if f"{prefix}literate_all" not in d:
                d[f"{prefix}literate_all"] = to_num(r.get("total_all_sexes"))
                d[f"{prefix}literate_male"] = to_num(r.get("male"))
                d[f"{prefix}literate_female"] = to_num(r.get("female"))
        elif indicator_lower == "population >=10":
            if f"{prefix}pop_10plus" not in d:
                d[f"{prefix}pop_10plus"] = to_num(r.get("total_all_sexes"))
                d[f"{prefix}pop_10plus_male"] = to_num(r.get("male"))
                d[f"{prefix}pop_10plus_female"] = to_num(r.get("female"))
        elif indicator_lower.startswith("never to school") and "all" in indicator_lower:
            if f"{prefix}never_school_all" not in d:
                d[f"{prefix}never_school_all"] = to_num(r.get("total_all_sexes"))
        elif indicator_lower.startswith("out of school"):
            if f"{prefix}out_of_school_5_16" not in d:
                d[f"{prefix}out_of_school_5_16"] = to_num(r.get("total_all_sexes"))
        elif indicator_lower == "ever attended":
            if f"{prefix}ever_attended" not in d:
                d[f"{prefix}ever_attended"] = to_num(r.get("total_all_sexes"))

    # Accumulate into merged districts
    out = {}
    for raw_name, d in raw_out.items():
        key = d.pop("_key", None)
        if not key or not d:
            continue
        accumulate(out, key, d)

    # For merged districts, literacy_ratio fields got summed (wrong for rates).
    # Recompute from aggregated counts: literate / pop_10plus * 100
    for key in _MERGED_DISTRICTS:
        if key in out:
            lit = out[key].get(f"{prefix}literate_all")
            pop10 = out[key].get(f"{prefix}pop_10plus")
            if lit is not None and pop10 and pop10 > 0:
                out[key][f"{prefix}literacy_ratio_all"] = round(lit / pop10 * 100, 2)
            else:
                out[key].pop(f"{prefix}literacy_ratio_all", None)
            # Recompute male/female ratios from aggregated gender counts
            lit_m = out[key].get(f"{prefix}literate_male")
            pop10_m = out[key].get(f"{prefix}pop_10plus_male")
            if lit_m is not None and pop10_m and pop10_m > 0:
                out[key][f"{prefix}literacy_ratio_male"] = round(lit_m / pop10_m * 100, 2)
            else:
                out[key].pop(f"{prefix}literacy_ratio_male", None)
            lit_f = out[key].get(f"{prefix}literate_female")
            pop10_f = out[key].get(f"{prefix}pop_10plus_female")
            if lit_f is not None and pop10_f and pop10_f > 0:
                out[key][f"{prefix}literacy_ratio_female"] = round(lit_f / pop10_f * 100, 2)
            else:
                out[key].pop(f"{prefix}literacy_ratio_female", None)

    # Compute illiterate_all = pop_10plus - literate_all
    for key, vals in out.items():
        pop10 = vals.get(f"{prefix}pop_10plus")
        lit = vals.get(f"{prefix}literate_all")
        if pop10 is not None and lit is not None:
            vals[f"{prefix}illiterate_all"] = round(pop10 - lit)
        # Clean up intermediate fields (not needed in final output)
        for tmp in (f"{prefix}pop_10plus", f"{prefix}pop_10plus_male", f"{prefix}pop_10plus_female",
                    f"{prefix}literate_male", f"{prefix}literate_female"):
            vals.pop(tmp, None)

    out = {k: v for k, v in out.items() if v}
    return out

def load_education_table_clean(path, year):
    """Load education from a clean combined CSV (2017 format: one row per district)."""
    prefix = f"t_edu_{year}_"
    rows = read_csv(path)
    out = {}
    for r in rows:
        key = apply_crosswalk(norm(r.get("district", "")))
        if not key:
            continue
        vals = {
            f"{prefix}total":         to_num(r.get("total_literate") or r.get("total_population")),
            f"{prefix}below_primary": to_num(r.get("below_primary")),
            f"{prefix}primary":       to_num(r.get("primary")),
            f"{prefix}middle":        to_num(r.get("middle")),
            f"{prefix}matric":        to_num(r.get("matric")),
            f"{prefix}intermediate":  to_num(r.get("intermediate")),
            f"{prefix}graduate":      to_num(r.get("graduate")),
            f"{prefix}masters_above": to_num(r.get("masters_above")),
        }
        accumulate(out, key, vals)
    return out

def _parse_edu_sindh_format(fpath, prefix):
    """Parse Sindh-style Table 13: DISTRICT, LOCALITY, SEX, AGE GROUP columns."""
    out = {}
    rows = read_csv(fpath)
    for r in rows:
        district = r.get("DISTRICT", "").strip()
        locality = r.get("LOCALITY", "").strip()
        sex = r.get("SEX", "").strip()
        age = r.get("SEX/ AGE GROUP (IN YEARS)", "").strip()

        if locality != "ALL LOCALITIES" or sex != "ALL SEXES":
            continue
        if "5 &" not in age and "5 AND" not in age.upper():
            continue

        key = apply_crosswalk(norm(district))
        if not key:
            continue

        grad2 = to_num(r.get("GRADUATE (2 YEARS)"))
        grad4 = to_num(r.get("GRADUATE (4 YEARS)"))
        masters = to_num(r.get("MASTERS"))
        mphil = to_num(r.get("M.Phil/Ph.D"))
        graduate = (grad2 or 0) + (grad4 or 0) if (grad2 is not None or grad4 is not None) else None
        masters_above = (masters or 0) + (mphil or 0) if (masters is not None or mphil is not None) else None

        out[key] = {
            f"{prefix}total":         to_num(r.get("TOTAL")),
            f"{prefix}never_attended":to_num(r.get("NEVER ATTENDED")),
            f"{prefix}below_primary": to_num(r.get("BELOW PRIMARY")),
            f"{prefix}primary":       to_num(r.get("PRIMARY")),
            f"{prefix}middle":        to_num(r.get("MIDDLE")),
            f"{prefix}matric":        to_num(r.get("MATRIC")),
            f"{prefix}intermediate":  to_num(r.get("INTERMEDIATE")),
            f"{prefix}graduate":      graduate,
            f"{prefix}masters_above": masters_above,
        }
    return out

def _parse_edu_hierarchical_format(fpath, prefix):
    """Parse hierarchical Table 13: DISTRICT header rows, then sub-rows.
    Structure per district:
      DISTRICT_NAME DISTRICT,,,,,,...
      ALL LOCALITIES,,,,,,...
      ALL SEXES,,,,,,...
      5 &  ABOVE, total, never_attended, below_primary, primary, middle, matric, intermediate, grad2, grad4, masters, mphil, diploma, others
    Numbers may have commas and quotes: ' 11,151,025 '
    """
    import csv as _csv
    out = {}
    # Use csv.reader to properly handle quoted fields with commas in numbers
    with open(fpath, newline="", encoding="utf-8-sig") as f:
        raw_lines = f.readlines()

    # Find data start (after "1,2,3,..." row)
    data_start = 0
    for i, line in enumerate(raw_lines):
        if line.strip().startswith("1,2,"):
            data_start = i + 1
            break

    current_district = None
    current_raw = None
    in_all_localities = False
    in_all_sexes = False
    got = set()   # raw census districts already read, not crosswalked keys

    for line in raw_lines[data_start:]:
        # Parse with csv.reader to handle quoted fields like " 11,151,025 "
        parsed = list(_csv.reader([line]))[0]
        first = (parsed[0] or "").strip()
        first_upper = first.upper()

        # District header. Track the RAW census district as well as its
        # crosswalked key: five post-2017 splits (Chitral, Kohistan, Kalat,
        # Killa Abdullah, Loralai) map two or three census districts onto one
        # key, and each successor's block must be read and summed. Keying
        # `got` on the crosswalked name skipped every successor after the
        # first, so until 13 Sep 2026 t_edu_2023_* for those five districts
        # was one successor's count over a combined-district population.
        if first_upper.endswith("DISTRICT") or first_upper.endswith("PROTECTED AREA"):
            name = re.sub(r"\s+(DISTRICT|PROTECTED AREA)\s*$", "", first, flags=re.I).strip()
            current_raw = norm(name)
            current_district = apply_crosswalk(current_raw)
            in_all_localities = False
            in_all_sexes = False
            continue

        # Tehsil/taluka = stop
        if any(kw in first_upper for kw in ("TEHSIL", "TALUKA", "SUB-DIVISION", "SUB DIVISION")):
            current_district = None
            current_raw = None
            in_all_localities = False
            in_all_sexes = False
            continue

        if not current_district or current_raw in got:
            continue

        # Track locality/sex context
        if first_upper == "ALL LOCALITIES":
            in_all_localities = True
            in_all_sexes = False
            continue
        if first_upper == "ALL SEXES" and in_all_localities:
            in_all_sexes = True
            continue
        if first_upper in ("MALE", "FEMALE", "TRANSGENDER"):
            in_all_sexes = False
            continue
        if first_upper in ("RURAL", "URBAN"):
            in_all_localities = False
            in_all_sexes = False
            continue

        # The row we want: "5 & ABOVE" under ALL LOCALITIES + ALL SEXES
        if in_all_localities and in_all_sexes and "5 &" in first_lower(first):
            # Columns: 0=age, 1=total, 2=never, 3=below_primary, 4=primary, 5=middle,
            #          6=matric, 7=intermediate, 8=grad2, 9=grad4, 10=masters, 11=mphil, 12=diploma, 13=others
            def _g(idx):
                return to_num(parsed[idx]) if len(parsed) > idx else None

            grad2 = _g(8); grad4 = _g(9)
            masters = _g(10); mphil = _g(11)
            graduate = (grad2 or 0) + (grad4 or 0) if (grad2 is not None or grad4 is not None) else None
            masters_above = (masters or 0) + (mphil or 0) if (masters is not None or mphil is not None) else None

            # Summed, not assigned: a second successor of a split district
            # adds to the first (counts only; percentages are derived later).
            accumulate(out, current_district, {
                f"{prefix}total":         _g(1),
                f"{prefix}never_attended":_g(2),
                f"{prefix}below_primary": _g(3),
                f"{prefix}primary":       _g(4),
                f"{prefix}middle":        _g(5),
                f"{prefix}matric":        _g(6),
                f"{prefix}intermediate":  _g(7),
                f"{prefix}graduate":      graduate,
                f"{prefix}masters_above": masters_above,
            })
            got.add(current_raw)
            in_all_sexes = False

    return out

def first_lower(s):
    """Helper: lowercase version of a string."""
    return s.lower()

def load_education_2023_raw(raw_dir):
    """Table 13 (2023): Read all raw per-province CSVs.
    Sindh has a different format (flat with DISTRICT/LOCALITY/SEX/AGE columns),
    while other provinces use a hierarchical format."""
    prefix = "t_edu_2023_"
    out = {}
    for fpath in sorted(raw_dir.glob("table_13_*.csv")):
        # Detect format: Sindh has "DISTRICT,LOCALITY,SEX" header; others have a table title
        with open(fpath, encoding="utf-8-sig") as f:
            first_line = f.readline()

        if "LOCALITY" in first_line.upper():
            parsed = _parse_edu_sindh_format(fpath, prefix)
        else:
            parsed = _parse_edu_hierarchical_format(fpath, prefix)

        # Use accumulate instead of dict.update to handle merged districts
        for key, vals in parsed.items():
            accumulate(out, key, vals)
        print(f"    {fpath.name}: {len(parsed)} districts")
    return out

def compute_education_pcts(vals, year):
    """Derive t_edu_<year>_pct_* from the t_edu_<year>_* counts in `vals`, in place.

    Shared by the full build and by etl/rebuild_education_2023.py, so a
    re-parse of one year's Table 13 derives its percentages the same way.
    """
    prefix = f"t_edu_{year}_"
    total = vals.get(f"{prefix}total")
    if not total or total <= 0:
        return
    levels = ("below_primary", "primary", "middle", "matric",
              "intermediate", "graduate", "masters_above")
    for level in levels:
        count = vals.get(f"{prefix}{level}")
        if count is not None:
            vals[f"{prefix}pct_{level}"] = round(count / total * 100, 2)
    # % never attended: the explicit count if the table gives one, else the
    # residual total - sum(levels), and only when that residual is more than
    # rounding noise (>5%).
    never = vals.get(f"{prefix}never_attended")
    if never is not None:
        vals[f"{prefix}pct_never_attended"] = round(never / total * 100, 2)
    else:
        attended_sum = sum(vals.get(f"{prefix}{lvl}", 0) or 0 for lvl in levels)
        residual = total - attended_sum
        if attended_sum > 0 and residual / total > 0.05:
            vals[f"{prefix}pct_never_attended"] = round(residual / total * 100, 2)
    matric_plus = sum(filter(None, [
        vals.get(f"{prefix}matric"),
        vals.get(f"{prefix}intermediate"),
        vals.get(f"{prefix}graduate"),
        vals.get(f"{prefix}masters_above"),
    ]))
    if matric_plus > 0:
        vals[f"{prefix}pct_matric_plus"] = round(matric_plus / total * 100, 2)


def load_employment_table_clean(path, year):
    """Load employment from a clean combined CSV (2017 format: one row per district)."""
    prefix = f"t_emp_{year}_"
    rows = read_csv(path)
    out = {}
    for r in rows:
        key = apply_crosswalk(norm(r.get("district", "")))
        if not key:
            continue
        vals = {
            f"{prefix}total":         to_num(r.get("total_population")),
            f"{prefix}worked":        to_num(r.get("worked")),
            f"{prefix}seeking_work":  to_num(r.get("seeking_work")),
            f"{prefix}student":       to_num(r.get("student")),
            f"{prefix}house_keeping": to_num(r.get("house_keeping")),
        }
        accumulate(out, key, vals)

    # Compute derived rates (so 2017 rates are comparable with 2023)
    for key, d in out.items():
        pop = d.get(f"{prefix}total")
        emp = d.get(f"{prefix}worked")
        unemp = d.get(f"{prefix}seeking_work")
        if pop and pop > 0:
            lf = (emp or 0) + (unemp or 0)
            d[f"{prefix}lfpr"] = round(lf / pop * 100, 2)
            d[f"{prefix}employment_ratio"] = round((emp or 0) / pop * 100, 2)
            d[f"{prefix}unemployment_rate"] = round(unemp / lf * 100, 2) if lf > 0 else None

    return out

def load_employment_2023_raw(raw_dir):
    """Table 14 (2023): Read raw per-province CSVs directly.

    The 2023 census changed the employment classification vs 2017.
    2017 had: Worked, Seeking Work, Student, House Keeping, Others.
    2023 has: Population (10+), Employed (with sub-categories),
              Unemployed, Not in LF & Students (15-24 only).

    Columns: indicator, total, male, female, trans, rural_total, rural_male,
             rural_female, rural_trans, urban_total, urban_male, urban_female,
             urban_trans.

    We store both the raw counts AND compute derived rates (LFPR,
    unemployment rate, employment ratio) that are comparable across years.
    """
    prefix = "t_emp_2023_"
    out = {}
    for fpath in sorted(raw_dir.glob("table_14_*.csv")):
        with open(fpath, newline="", encoding="utf-8-sig") as f:
            raw_lines = f.readlines()

        current_raw = None
        current_key = None
        got_raw = set()
        pending = {}      # raw_name -> {indicator vals}

        # Indicator → (field_name, also_store_male_female)
        # Cols: [0]=indicator, [1]=total, [2]=male, [3]=female
        INDICATOR_MAP = {
            "population":               ("total",           True),
            "employed":                  ("worked",          True),
            "paid employee":             ("paid_employee",   False),
            "own account (agri)":        ("own_account_agri", False),
            "own account (non-a)":       ("own_account_nonagri", False),
            "employer":                  ("employer",        False),
            "unpaid f.helper (agri)":    ("unpaid_agri",     False),
            "unpaid f.helper (non-a)":   ("unpaid_nonagri",  False),
            "unemployed":                ("seeking_work",    True),
        }

        for line in raw_lines:
            line = line.strip()
            if not line or line.startswith("1,2,"):
                continue
            parts = [p.strip().strip('"') for p in line.split(",")]
            first = parts[0]

            if first.upper().endswith("DISTRICT") or first.upper().endswith("PROTECTED AREA"):
                if current_raw and current_raw in pending:
                    accumulate(out, current_key, pending[current_raw])
                name = re.sub(r"\s+(DISTRICT|PROTECTED AREA)\s*$", "", first, flags=re.I).strip()
                current_raw = norm(name)
                current_key = apply_crosswalk(current_raw)
                if current_raw not in got_raw:
                    pending[current_raw] = {}
                continue

            if any(kw in first.upper() for kw in ("TEHSIL", "TALUKA", "SUB-DIVISION", "SUB DIVISION")):
                if current_raw and current_raw in pending:
                    accumulate(out, current_key, pending[current_raw])
                    got_raw.add(current_raw)
                current_raw = None
                current_key = None
                continue

            if not current_raw or not current_key or current_raw in got_raw:
                continue

            indicator = first.lower().strip()
            total_val = to_num(parts[1]) if len(parts) > 1 else None
            male_val  = to_num(parts[2]) if len(parts) > 2 else None
            female_val = to_num(parts[3]) if len(parts) > 3 else None

            if indicator in INDICATOR_MAP:
                field, store_gender = INDICATOR_MAP[indicator]
                pending[current_raw][f"{prefix}{field}"] = total_val
                if store_gender:
                    pending[current_raw][f"{prefix}{field}_male"] = male_val
                    pending[current_raw][f"{prefix}{field}_female"] = female_val
            elif "not l.f" in indicator and "stud" in indicator:
                pending[current_raw][f"{prefix}not_lf_student_youth"] = total_val
                pending[current_raw][f"{prefix}not_lf_student_youth_male"] = male_val
                pending[current_raw][f"{prefix}not_lf_student_youth_female"] = female_val
                # This is the last indicator per district block
                accumulate(out, current_key, pending[current_raw])
                got_raw.add(current_raw)
                current_raw = None
                current_key = None

        # Flush any remaining
        if current_raw and current_raw in pending and current_raw not in got_raw:
            accumulate(out, current_key, pending[current_raw])

        print(f"    {fpath.name}: parsed")

    # ── Compute derived rates ──
    for key, d in out.items():
        pop = d.get(f"{prefix}total")
        emp = d.get(f"{prefix}worked")
        unemp = d.get(f"{prefix}seeking_work")

        if pop and pop > 0:
            lf = (emp or 0) + (unemp or 0)
            d[f"{prefix}lfpr"] = round(lf / pop * 100, 2)
            d[f"{prefix}employment_ratio"] = round((emp or 0) / pop * 100, 2)
            d[f"{prefix}unemployment_rate"] = round(unemp / lf * 100, 2) if lf > 0 else None

            # Not-in-labour-force residual (includes house keeping, elderly, etc.)
            not_lf = pop - lf
            d[f"{prefix}not_in_lf"] = round(not_lf)

            # Employment composition (% of employed)
            if emp and emp > 0:
                paid = d.get(f"{prefix}paid_employee", 0) or 0
                own_a = d.get(f"{prefix}own_account_agri", 0) or 0
                own_na = d.get(f"{prefix}own_account_nonagri", 0) or 0
                employer = d.get(f"{prefix}employer", 0) or 0
                unpaid = (d.get(f"{prefix}unpaid_agri", 0) or 0) + (d.get(f"{prefix}unpaid_nonagri", 0) or 0)
                d[f"{prefix}pct_paid_employee"] = round(paid / emp * 100, 2)
                d[f"{prefix}pct_self_employed"] = round((own_a + own_na + employer) / emp * 100, 2)
                d[f"{prefix}pct_unpaid_family"] = round(unpaid / emp * 100, 2)

        # Gender rates
        for sex, label in [("male", "male"), ("female", "female")]:
            pop_s = d.get(f"{prefix}total_{sex}")
            emp_s = d.get(f"{prefix}worked_{sex}")
            unemp_s = d.get(f"{prefix}seeking_work_{sex}")
            if pop_s and pop_s > 0:
                lf_s = (emp_s or 0) + (unemp_s or 0)
                d[f"{prefix}lfpr_{label}"] = round(lf_s / pop_s * 100, 2)
                d[f"{prefix}employment_ratio_{label}"] = round((emp_s or 0) / pop_s * 100, 2)
                d[f"{prefix}unemployment_rate_{label}"] = round((unemp_s or 0) / lf_s * 100, 2) if lf_s > 0 else None

        # Clean up sub-category counts (keep only derived rates + main counts)
        for tmp in ("paid_employee", "own_account_agri", "own_account_nonagri",
                     "employer", "unpaid_agri", "unpaid_nonagri",
                     "total_male", "total_female", "worked_male", "worked_female",
                     "seeking_work_male", "seeking_work_female",
                     "not_lf_student_youth_male", "not_lf_student_youth_female"):
            d.pop(f"{prefix}{tmp}", None)

    out = {k: v for k, v in out.items() if v}
    return out

def load_table15_2017(path):
    """Table 15 (2017): education attainment (population 5+ by highest level completed)."""
    prefix = "t15_2017_"
    rows = read_csv(path)
    out = {}
    for r in rows:
        key = apply_crosswalk(norm(r.get("district", "")))
        if not key:
            continue
        vals = {
            f"{prefix}total":              to_num(r.get("total_population")),
            f"{prefix}never_attended":     to_num(r.get("never_attended")),
            f"{prefix}below_primary":      to_num(r.get("below_primary")),
            f"{prefix}primary":            to_num(r.get("primary")),
            f"{prefix}middle":             to_num(r.get("middle")),
            f"{prefix}matric":             to_num(r.get("matric")),
            f"{prefix}intermediate":       to_num(r.get("intermediate")),
            f"{prefix}graduate":           to_num(r.get("graduate")),
            f"{prefix}masters_above":      to_num(r.get("masters_above")),
            f"{prefix}diploma_certificate":to_num(r.get("diploma_certificate")),
        }
        accumulate(out, key, vals)

    # Recompute derived rates from summed counts
    for key, d in out.items():
        total = d.get(f"{prefix}total")
        never = d.get(f"{prefix}never_attended")
        d[f"{prefix}pct_never_attended"] = round(never / total * 100, 2) if total and never is not None else None
        matric_plus = sum(filter(None, [
            d.get(f"{prefix}matric"), d.get(f"{prefix}intermediate"),
            d.get(f"{prefix}graduate"), d.get(f"{prefix}masters_above"),
            d.get(f"{prefix}diploma_certificate"),
        ]))
        d[f"{prefix}pct_matric_plus"] = round(matric_plus / total * 100, 2) if total else None
    return out



# load_table16_2017() removed — redundant with load_employment_table_clean() + load_table16_2017_pdfs()
# which together produce the same data under the unified t_emp_2017_ prefix with gender breakdowns.


# ── Table 16 PDF parser (gender-disaggregated 2017 employment) ──────────────

def _pdftotext(path):
    """Run pdftotext with layout mode and return text."""
    out = subprocess.check_output(
        ["pdftotext", "-layout", "-nopgbrk", str(path), "-"],
        stderr=subprocess.STDOUT,
    )
    return out.decode("utf-8", errors="ignore")


def _parse_10_above_row(lines, start_idx):
    """Find '10 & ABOVE' row and return 6 values: pop, worked, seeking, student, house_keeping, others."""
    for i in range(start_idx, min(start_idx + 5, len(lines))):
        m = re.search(r"10\s*[&]\s*ABOVE\s+", lines[i], re.I)
        if m:
            rest = lines[i][m.end():]
            parts = re.split(r"\s{2,}", rest.strip())
            vals = []
            for p in parts:
                p = p.strip()
                if re.match(r"^[\d,]+$", p):
                    val = p.replace(",", "")
                    vals.append(int(val) if val.isdigit() else None)
                elif p in ("-", "–"):
                    vals.append(0)
            if len(vals) >= 6:
                return vals[:6]
            # Fallback: grab all numbers
            nums = re.findall(r"[\d,]+", rest)
            if len(nums) >= 6:
                return [int(n.replace(",", "")) for n in nums[:6]]
    return None


def _extract_district_name_from_pdf(text, filename):
    """Extract district name from Table 16 PDF header or filename."""
    m = re.search(r"([A-Z][A-Z\s\.\-/\(\)]+?)\s+DISTRICT", text[:500])
    if m:
        raw = re.sub(r"TABLE.*", "", m.group(1).strip()).strip()
        raw = re.sub(r"\s+", " ", raw)
        if len(raw) > 2:
            return raw.title().strip()
    base = os.path.basename(filename)
    name_part = re.sub(r"^\d+_", "", base)
    name_part = name_part.replace("_table16", "").replace(".pdf", "").replace("_", " ")
    return name_part.title().strip()


def load_table16_2017_pdfs(pdf_dir):
    """Parse all Table 16 PDFs to extract gender-disaggregated employment (10+ population).

    Adds male/female breakdowns of worked, seeking_work, student, house_keeping
    to the t_emp_2017_ prefix, plus computes gender-specific rates.
    """
    prefix = "t_emp_2017_"
    out = {}

    for fname in sorted(os.listdir(pdf_dir)):
        if not fname.lower().endswith(".pdf"):
            continue
        fpath = os.path.join(str(pdf_dir), fname)
        try:
            text = _pdftotext(fpath)
        except Exception as e:
            print(f"  WARNING: pdftotext failed for {fname}: {e}")
            continue

        district_raw = _extract_district_name_from_pdf(text, fname)
        key = apply_crosswalk(norm(district_raw))
        if not key:
            continue

        lines = text.split("\n")

        # Find OVERALL section
        overall_start = None
        rural_start = None
        for i, line in enumerate(lines):
            if re.search(r"\bOVER\s*ALL\b", line, re.I) and overall_start is None:
                overall_start = i
            if re.search(r"\bRURAL\b", line, re.I) and overall_start is not None and rural_start is None:
                for j in range(i, min(i + 5, len(lines))):
                    if re.search(r"ALL\s+SEXES", lines[j], re.I):
                        rural_start = i
                        break

        if overall_start is None:
            print(f"  WARNING: No OVERALL section in {fname}")
            continue

        end = rural_start if rural_start else len(lines)
        section = lines[overall_start:end]

        # Find sex section headers
        sex_idx = {}
        for i, line in enumerate(section):
            stripped = line.strip().rstrip("- –")
            if re.search(r"^ALL\s+SEXES\s*$", stripped, re.I):
                sex_idx["all"] = i
            elif re.match(r"^MALE\s*$", stripped, re.I):
                sex_idx["male"] = i
            elif re.match(r"^FEMALE\s*$", stripped, re.I):
                sex_idx["female"] = i

        vals = {}
        for sex_key, idx in sex_idx.items():
            row = _parse_10_above_row(section, idx + 1)
            if row is None:
                continue
            sfx = "" if sex_key == "all" else f"_{sex_key}"
            vals[f"{prefix}total{sfx}"] = row[0]
            vals[f"{prefix}worked{sfx}"] = row[1]
            vals[f"{prefix}seeking_work{sfx}"] = row[2]
            vals[f"{prefix}student{sfx}"] = row[3]
            vals[f"{prefix}house_keeping{sfx}"] = row[4]

        accumulate(out, key, vals)

    # Compute derived rates (total, male, female)
    for key, d in out.items():
        for sfx in ("", "_male", "_female"):
            pop = d.get(f"{prefix}total{sfx}")
            emp = d.get(f"{prefix}worked{sfx}")
            unemp = d.get(f"{prefix}seeking_work{sfx}")
            if pop and pop > 0:
                lf = (emp or 0) + (unemp or 0)
                d[f"{prefix}lfpr{sfx}"] = round(lf / pop * 100, 2)
                d[f"{prefix}employment_ratio{sfx}"] = round((emp or 0) / pop * 100, 2)
                d[f"{prefix}unemployment_rate{sfx}"] = round(unemp / lf * 100, 2) if lf > 0 else None

    return out


# ── PSLM 2019-20 aggregation ────────────────────────────────────────────────

# Crosswalk: PSLM district label → normalised GeoJSON name
PSLM_DISTRICT_CROSSWALK = {
    "bajur": "bajaur agency",
    "bunair": "buner",
    "charsada": "charsadda",
    "d. i. khan": "dera ismail khan",
    "tor garh": "tor ghar",
    "d. g. khan": "dera ghazi khan",
    "jehlum": "jhelum",
    "t.t. singh": "toba tek singh",
    "muzaffar garh": "muzaffargarh",
    "mir pur khas": "mirpurkhas",
    "nowshero feroze": "naushehro feroze",
    "shahdadkot": "kambar shahdadkot",
    "shaheed banazir abad": "shaheed benazirabad",
    "sujawal": "sajawal",
    "umer kot": "umerkot",
    "kachhi/ bolan": "kachhi",
    "kech/turbat": "kech",
    "nasirabad/ tamboo": "nasirabad",
    "musa khel": "musakhail",
    "shaheed sikandar abad": "sherani",
    "sibbi": "sibi",
    "bhakhar": "bhakkar",
    # Karachi's 7 districts are now separate polygons; map PSLM labels to keys.
    "karachi central": "karachi central",
    "karachi east": "karachi east",
    "karachi malir": "malir",
    "karachi south": "karachi south",
    "karachi west": "karachi west",
    "korangi": "korangi",
}


_PSLM_FIES_CSV = "pslm2019_district_fies.csv"


def load_pslm_fies(etl_dir=None):
    """District-level FIES food insecurity, PSLM 2019-20, as published by PBS.

    Why the published figures rather than a recomputation from `seck.dta`:
    PBS follows FAO's FIES methodology, which estimates prevalence with a
    one-parameter (Rasch) item-response model rather than a raw-score cutoff.
    Recomputing "raw score >= 4" from the microdata reproduces the *ranking*
    almost exactly (Pearson 0.93, Spearman 0.91 across 112 districts) but sits
    about 1.3x low on the level, because the two estimators are not the same
    statistic. Shipping PBS's own number keeps Pakistan Data Atlas consistent with the
    published series.

    Crucially this is a WHOLE-DISTRICT figure, urban and rural, because PSLM
    2019-20 is a district-representative round that codes urban by district.
    HIES 2024-25 cannot produce this at all — see HIES_DISTRICT_COVERAGE.md.
    It reaches 111 districts including all six Karachi districts, Korangi and
    Malir, which the rural-only HIES series necessarily leaves empty.

    Source: https://pslm-sdgs.data.gov.pk/districtlevel  (Fies/GetBarData,
    QID 1187 "FIES MODERATE OR SEVERE DISTRICT LEVEL", YearID 21 = 2019-20).
    Districts PBS returns as 0 are suppressed in their output, not zero
    prevalence, and are dropped rather than published as zeros.
    """
    import csv
    from pathlib import Path

    etl_dir = Path(etl_dir) if etl_dir else Path(__file__).resolve().parent
    path = etl_dir / _PSLM_FIES_CSV
    if not path.exists():
        raise FileNotFoundError(f"PSLM district FIES table not found at {path}")

    out = {}
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            val = row.get("fies_modsev_pct", "").strip()
            if not val:
                continue
            pct = float(val)
            if pct <= 0:
                continue
            out[row["district_key"]] = {
                "pslm_fies_food_insecurity_pct": round(pct, 1),
                "pslm_fies_coverage": "whole_district",
                "pslm_fies_year": "2019-20",
            }
    print(f"  PSLM FIES 2019-20: {len(out)} districts (whole-district, urban+rural)")
    return out


def load_pslm(pslm_dir, census_pop=None):
    """Aggregate PSLM 2019-20 microdata to district-level indicators.

    Key design: map district codes to GeoJSON keys BEFORE groupby, so
    Karachi sub-districts (7), Kohistan (3), Chitral (2) are naturally
    aggregated with proper survey weights.

    Post-stratifies to census population and applies n<30 suppression.
    Returns: { norm_district: { indicator: value, ... } }
    """
    import pandas as pd

    prefix = "pslm_"
    out = {}

    # ── Load weight file ───────────────────────────────────────────
    weight_path = pslm_dir / "weight_file.dta"
    wdf = pd.read_stata(str(weight_path), convert_categoricals=False)
    wdf["psu"] = wdf["psu"].astype(int)
    weights = wdf.set_index("psu")["weights"].to_dict()

    # ── Load district labels & build code→geojson_key map ──────────
    with pd.io.stata.StataReader(str(pslm_dir / "roster.dta")) as reader:
        dist_labels = reader.value_labels().get("district", {})

    dist_code_to_key = {}
    for code, label in dist_labels.items():
        label_lower = label.strip().lower()
        if label_lower in PSLM_DISTRICT_CROSSWALK:
            dist_code_to_key[code] = PSLM_DISTRICT_CROSSWALK[label_lower]
        else:
            dist_code_to_key[code] = apply_crosswalk(norm(label_lower))

    # ── Post-stratification calibration ─────────────────────────
    pslm_cal = {}
    if census_pop:
        _roster_cal = pd.read_stata(str(pslm_dir / "roster.dta"), convert_categoricals=False,
                                    columns=["hhcode", "psu", "district"])
        _roster_cal["psu_int"] = _roster_cal["psu"].astype(int)
        _roster_cal["w"] = _roster_cal["psu_int"].map(weights)
        _roster_cal["dk"] = _roster_cal["district"].map(dist_code_to_key)
        for dk_val in _roster_cal["dk"].dropna().unique():
            if not dk_val or dk_val not in census_pop:
                continue
            w_pop = _roster_cal[_roster_cal["dk"] == dk_val]["w"].sum()
            if w_pop > 0:
                pslm_cal[dk_val] = census_pop[dk_val]["pop_total"] / w_pop
        print(f"  PSLM base post-stratification: {len(pslm_cal)} districts")
        del _roster_cal

    # Track n_obs per district (min across sub-sections)
    n_obs_all = {}

    # ── 1. Literacy, numeracy, school attendance (secc1 + roster) ──
    print("  Loading PSLM education (secc1 + roster)...")
    roster = pd.read_stata(str(pslm_dir / "roster.dta"), convert_categoricals=False,
                           columns=["hhcode", "psu", "district", "idc", "age", "sb1q4"])
    roster["psu_int"] = roster["psu"].astype(int)
    roster["w"] = roster["psu_int"].map(weights)
    # Map district code to merged GeoJSON key
    roster["dk"] = roster["district"].map(dist_code_to_key)

    edu = pd.read_stata(str(pslm_dir / "secc1.dta"), convert_categoricals=False,
                        columns=["hhcode", "psu", "district", "idc",
                                 "sc1q1a", "sc1q2a", "sc1q3a", "sc1q01", "sc1q03", "sc1q11"])
    edu = edu.merge(roster[["hhcode", "idc", "age", "sb1q4", "w", "dk"]], on=["hhcode", "idc"], how="left")

    # Group by GeoJSON key (merged districts grouped together)
    agg_edu = {}
    for dk, grp in edu.groupby("dk"):
        if not dk:
            continue
        n_obs_all[dk] = min(n_obs_all.get(dk, float('inf')), len(grp))
        cal = pslm_cal.get(dk, 1.0)
        g10 = grp[grp["age"] >= 10]
        g5_16 = grp[(grp["age"] >= 5) & (grp["age"] <= 16)]
        currently_attending = grp[grp["sc1q01"] == 3]

        w10 = (g10["w"] * cal).sum()
        w5_16 = (g5_16["w"] * cal).sum()

        d = {}
        if w10 > 0:
            literate = (g10[(g10["sc1q1a"] == 1) & (g10["sc1q2a"] == 1)]["w"] * cal).sum()
            d[f"{prefix}literacy_rate"] = round(literate / w10 * 100, 2)
            numerate = (g10[g10["sc1q3a"] == 1]["w"] * cal).sum()
            d[f"{prefix}numeracy_rate"] = round(numerate / w10 * 100, 2)
            never = (g10[g10["sc1q01"] == 1]["w"] * cal).sum()
            d[f"{prefix}pct_never_attended"] = round(never / w10 * 100, 2)

        if w5_16 > 0:
            attending = (g5_16[g5_16["sc1q01"] == 3]["w"] * cal).sum()
            d[f"{prefix}net_enrolment_rate"] = round(attending / w5_16 * 100, 2)

        w_att = (currently_attending["w"] * cal).sum()
        if w_att > 0:
            govt = (currently_attending[currently_attending["sc1q11"] == 1]["w"] * cal).sum()
            private = (currently_attending[currently_attending["sc1q11"].isin([2, 7])]["w"] * cal).sum()
            d[f"{prefix}pct_govt_school"] = round(govt / w_att * 100, 2)
            d[f"{prefix}pct_private_school"] = round(private / w_att * 100, 2)

        agg_edu[dk] = d

    # ── 2. Employment (sece) ───────────────────────────────────────
    # seaq01: "did … do any work for pay, profit or family gain during the
    #          last month at least for one hour?"  1=yes, 2=no
    # This is the ILO broad definition — includes unpaid family/subsistence work.
    # We split by gender because the male-female gap is huge and drives most of
    # the cross-district variation (rural female subsistence work vs urban norms).
    print("  Loading PSLM employment (sece)...")
    emp = pd.read_stata(str(pslm_dir / "sece.dta"), convert_categoricals=False,
                        columns=["hhcode", "psu", "district", "idc", "seaq01"])
    emp = emp.merge(roster[["hhcode", "idc", "age", "sb1q4", "w", "dk"]], on=["hhcode", "idc"], how="left")

    agg_emp = {}
    for dk, grp in emp.groupby("dk"):
        if not dk:
            continue
        n_obs_all[dk] = min(n_obs_all.get(dk, float('inf')), len(grp))
        cal = pslm_cal.get(dk, 1.0)
        g10 = grp[grp["age"] >= 10]
        w10 = (g10["w"] * cal).sum()
        if w10 > 0:
            employed = (g10[g10["seaq01"] == 1]["w"] * cal).sum()
            d = {f"{prefix}work_participation_rate": round(employed / w10 * 100, 2)}

            # Male (sb1q4==1)
            g10m = g10[g10["sb1q4"] == 1]
            w10m = (g10m["w"] * cal).sum()
            if w10m > 0:
                emp_m = (g10m[g10m["seaq01"] == 1]["w"] * cal).sum()
                d[f"{prefix}work_participation_male"] = round(emp_m / w10m * 100, 2)

            # Female (sb1q4==2)
            g10f = g10[g10["sb1q4"] == 2]
            w10f = (g10f["w"] * cal).sum()
            if w10f > 0:
                emp_f = (g10f[g10f["seaq01"] == 1]["w"] * cal).sum()
                d[f"{prefix}work_participation_female"] = round(emp_f / w10f * 100, 2)

            agg_emp[dk] = d

    # ── 3. Housing & ICT (secf1) ──────────────────────────────────
    print("  Loading PSLM housing & ICT (secf1)...")
    housing = pd.read_stata(str(pslm_dir / "secf1.dta"), convert_categoricals=False,
                            columns=["hhcode", "psu", "district", "sf1q11_1a", "sf1q11_1b"])
    housing["psu_int"] = housing["psu"].astype(int)
    housing["w"] = housing["psu_int"].map(weights)
    housing["dk"] = housing["district"].map(dist_code_to_key)

    agg_ict = {}
    for dk, grp in housing.groupby("dk"):
        if not dk:
            continue
        n_obs_all[dk] = min(n_obs_all.get(dk, float('inf')), len(grp))
        cal = pslm_cal.get(dk, 1.0)
        wtot = (grp["w"] * cal).sum()
        if wtot > 0:
            internet = (grp[grp["sf1q11_1a"] == 1]["w"] * cal).sum()
            mobile = (grp[grp["sf1q11_1b"] == 1]["w"] * cal).sum()
            agg_ict[dk] = {
                f"{prefix}pct_internet": round(internet / wtot * 100, 2),
                f"{prefix}pct_mobile": round(mobile / wtot * 100, 2),
            }

    # ── 4. Water & sanitation (secf2) ─────────────────────────────
    print("  Loading PSLM water & sanitation (secf2)...")
    wash = pd.read_stata(str(pslm_dir / "secf2.dta"), convert_categoricals=False,
                         columns=["hhcode", "psu", "district", "sf2q01", "sf2q11"])
    wash["psu_int"] = wash["psu"].astype(int)
    wash["w"] = wash["psu_int"].map(weights)
    wash["dk"] = wash["district"].map(dist_code_to_key)

    agg_wash = {}
    for dk, grp in wash.groupby("dk"):
        if not dk:
            continue
        n_obs_all[dk] = min(n_obs_all.get(dk, float('inf')), len(grp))
        cal = pslm_cal.get(dk, 1.0)
        wtot = (grp["w"] * cal).sum()
        if wtot > 0:
            piped = (grp[grp["sf2q01"].isin([1, 8])]["w"] * cal).sum()
            flush = (grp[grp["sf2q11"].isin([2, 3, 4, 5])]["w"] * cal).sum()
            no_toilet = (grp[grp["sf2q11"] == 1]["w"] * cal).sum()
            agg_wash[dk] = {
                f"{prefix}pct_piped_water": round(piped / wtot * 100, 2),
                f"{prefix}pct_flush_toilet": round(flush / wtot * 100, 2),
                f"{prefix}pct_no_toilet": round(no_toilet / wtot * 100, 2),
            }

    # ── 5. Household size (roster) ────────────────────────────────
    print("  Loading PSLM household size...")
    hh_sizes = roster.groupby(["hhcode", "dk"]).agg(
        members=("idc", "count"),
        w=("w", "first")
    ).reset_index()

    agg_hh = {}
    for dk, grp in hh_sizes.groupby("dk"):
        if not dk:
            continue
        n_obs_all[dk] = min(n_obs_all.get(dk, float('inf')), len(grp))
        cal = pslm_cal.get(dk, 1.0)
        wtot = (grp["w"] * cal).sum()
        if wtot > 0:
            avg_size = (grp["members"] * grp["w"] * cal).sum() / wtot
            agg_hh[dk] = {f"{prefix}avg_hh_size": round(avg_size, 2)}

    # ── Combine all PSLM indicators ──────────────────────────────
    all_dists = set(agg_edu) | set(agg_emp) | set(agg_ict) | set(agg_wash) | set(agg_hh)
    n_suppressed = 0
    for dk in all_dists:
        if dk not in out:
            out[dk] = {}
        for src in (agg_edu, agg_emp, agg_ict, agg_wash, agg_hh):
            if dk in src:
                out[dk].update(src[dk])
        # Apply n<30 suppression
        n = n_obs_all.get(dk, 0)
        if n == float('inf'):
            n = 0
        _suppress_low_n(out[dk], prefix, n)
        if n < MIN_SAMPLE_SIZE:
            n_suppressed += 1

    print(f"  PSLM: {len(out)} districts with indicators ({n_suppressed} suppressed for n<{MIN_SAMPLE_SIZE})")
    return out


# ── Economic Census ────────────────────────────────────────────────────────

def load_economic_census(ec_dir):
    """Parse Economic Census PSIC (Table 1) xlsx files.

    Extracts total establishments, workforce, and sector composition
    per district.  Returns: { norm_district: { ec_*: value, … } }

    Totals are PBS's printed totals: the last row of each block, "Others", has
    no PSIC code and is counted in the totals (and so in the denominator of
    the shares) but in none of the named sectors. A blank cell counts as zero,
    as it does in PBS's own totals.
    """
    import pandas as pd

    def count(v):
        v = to_num(v)
        return 0 if v is None or pd.isna(v) else v

    prefix = "ec_"
    TABLE1_FILES = {
        "PUNJAB":      "PUNJAB-DISTRICTS-PSIC-wise-1.xlsx",
        "SINDH":       "SINDH-DISTRICTS-PSIC-WISE.xlsx",
        "KPK":         "KPK-DISTRICTPSIC-WISE.xlsx",
        "BALOCHISTAN":  "BALOCHISTAN-DISTRICTPSIC-WISE.xlsx",
    }

    raw = {}  # norm_name -> accum dict

    for province, fname in TABLE1_FILES.items():
        fpath = ec_dir / fname
        if not fpath.exists():
            print(f"    WARNING: {fname} not found, skipping")
            continue

        df = pd.read_excel(str(fpath), header=None)
        current = None
        i = 0

        while i < len(df):
            val0 = df.iloc[i, 0]

            # District header: text in col 0, next row has "Sr" in col 0
            if pd.notna(val0) and isinstance(val0, str):
                s = str(val0).strip()
                # skip file-level title rows
                if any(kw in s for kw in ("Table 1", "Table-1", "Districts with")):
                    i += 1; continue
                if i + 1 < len(df):
                    nxt = df.iloc[i + 1, 0]
                    if pd.notna(nxt) and isinstance(nxt, str) and "Sr" in str(nxt):
                        key = apply_crosswalk(norm(s))
                        if key:
                            current = key
                            if current not in raw:
                                raw[current] = {
                                    f"{prefix}total_establishments": 0,
                                    f"{prefix}total_workforce": 0,
                                    "_agriculture": 0, "_manufacturing": 0,
                                    "_trade": 0, "_construction": 0, "_services": 0,
                                }
                        i += 1; continue

            # Data row: col 0 numeric Sr.No, col 2 PSIC code, col 3 establishments, col 4 workforce
            coded = df.shape[1] > 2 and pd.notna(df.iloc[i, 2])
            others = (df.shape[1] > 2 and not coded
                      and str(df.iloc[i, 1]).strip().lower() == "others")
            if current and (coded or others):
                try:
                    sr = int(df.iloc[i, 0]) if pd.notna(df.iloc[i, 0]) else None
                except (ValueError, TypeError):
                    sr = None

                if sr is not None:
                    psic = str(df.iloc[i, 2]).strip().replace(" to ", "-").replace(" ", "")
                    est = count(df.iloc[i, 3])
                    wf  = count(df.iloc[i, 4])

                    raw[current][f"{prefix}total_establishments"] += est
                    raw[current][f"{prefix}total_workforce"] += wf

                    if others:
                        pass   # unclassified: in the totals, in no sector
                    elif psic in ("01-03", "1-3", "0103"):
                        raw[current]["_agriculture"] += est
                    elif psic in ("10-33", "1033"):
                        raw[current]["_manufacturing"] += est
                    elif psic in ("45-47", "4547"):
                        raw[current]["_trade"] += est
                    elif psic in ("41-43", "4143"):
                        raw[current]["_construction"] += est
                    else:
                        raw[current]["_services"] += est
            i += 1

        print(f"    {fname}: parsed")

    # Compute derived indicators and clean up temp keys
    out = {}
    for key, d in raw.items():
        total = d[f"{prefix}total_establishments"]
        vals = {
            f"{prefix}total_establishments": total,
            f"{prefix}total_workforce": d[f"{prefix}total_workforce"],
            f"{prefix}avg_workers_per_est": round(d[f"{prefix}total_workforce"] / total, 2) if total else None,
            f"{prefix}pct_agriculture": round(d["_agriculture"] / total * 100, 2) if total else None,
            f"{prefix}pct_manufacturing": round(d["_manufacturing"] / total * 100, 2) if total else None,
            f"{prefix}pct_trade": round(d["_trade"] / total * 100, 2) if total else None,
            f"{prefix}pct_construction": round(d["_construction"] / total * 100, 2) if total else None,
            f"{prefix}pct_services": round(d["_services"] / total * 100, 2) if total else None,
        }
        accumulate(out, key, vals)

    print(f"  Economic Census: {len(out)} districts")
    return out


# ── LFS 2020-21 ───────────────────────────────────────────────────────────

LFS_DISTRICT_CROSSWALK = {
    "east": None,       # fragment — skip
    "west": None,       # fragment — skip
    "mardan": "mardan",  # fix duplicate "Mardan" / "MARDAN"
}

def _lfs_status(df):
    """(employed, unemployed) by PBS's definition, for either round.

    Employed: worked, helped in a family business, or was absent from a job they have.
    Unemployed: not employed and either looked for work and could start within two weeks,
    or could start and already has a job or business lined up. The questions carry the same
    numbers in both rounds from S9C1 on; "could start" is S9C6, whose codes 1 and 2 are
    this week and next in 2020-21, and 1 is yes in 2024-25.
    """
    def is_(col, *codes):
        return df[col].isin(codes)
    employed = is_("S5C1", 1) | is_("S5C2", 1) | is_("S5C3", 1)
    if "S5C4" in df:                      # 2024-25 splits help in a family business from absence
        employed |= is_("S5C4", 1)
        can_start = is_("S9C6", 1)
    else:
        can_start = is_("S9C6", 1, 2)
    unemployed = ~employed & can_start & (is_("S9C1", 1) | is_("S9C5", 1))
    return employed, unemployed


def _lfs_division(codes):
    """ISIC division (first two of four digits) from an industry column, leading zero or not."""
    import pandas as pd
    return pd.to_numeric(codes, errors="coerce").floordiv(100)


# What PBS published, on survey weights, ages 10 and over. LFS 2020-21 report, Table 3.3 and
# key findings; 2024-25 on the 13th ICLS basis, the one comparable with 2020-21.
LFS_PUBLISHED = {
    "2020-21": {"unemployment": 6.3, "unemployment, men": 5.5, "unemployment, women": 8.9,
                "agriculture": 37.4, "manufacturing": 14.9},
    "2024-25": {"unemployment": 6.9, "agriculture": 33.1},
}


def _check_lfs_national(df, rnd):
    """Stop the build if the microdata no longer gives PBS's national figures.

    Until December 2026 the 2020-21 round read the wrong questions: 0.6 per cent unemployment
    against PBS's 6.3, and employment status where the industry code should have been. Nothing
    failed, because no total was compared with a published one. SystemExit, because the caller
    turns ordinary exceptions into a warning.
    """
    d = df[df["S4C6"] >= 10]
    w, emp, un = d["Weights"], d["employed"], d["unemployed"]
    def rate(m):
        return 100 * w[un & m].sum() / w[(emp | un) & m].sum()
    def share(lo, hi):
        known = emp & d["division"].notna()
        return 100 * w[known & d["division"].between(lo, hi)].sum() / w[known].sum()
    got = {"unemployment": rate(emp | un), "unemployment, men": rate(d["S4C5"] == 1),
           "unemployment, women": rate(d["S4C5"] == 2),
           "agriculture": share(1, 3), "manufacturing": share(10, 33)}
    for name, want in LFS_PUBLISHED[rnd].items():
        print(f"    {name}: {got[name]:.2f} (PBS {want})")
        if abs(got[name] - want) > 0.15:
            raise SystemExit(f"LFS {rnd}: {name} is {got[name]:.2f}, PBS published {want}")


def load_lfs_2021(lfs_dir, census_pop=None):
    """Aggregate LFS 2020-21 microdata to district-level labour indicators.

    Key design: reads in chunks (file is ~1 GB), maps district text names
    through crosswalk, computes weighted employment and LFPR indicators.

    Post-stratification: if census_pop is provided, reweights observations
    so that male/female weighted totals match 2023 census proportions.

    Minimum sample-size: districts with < MIN_SAMPLE_SIZE observations
    have all indicators suppressed (set to None) with a low_n flag.

    Returns: { norm_district: { lfs21_*: value, … } }
    """
    import pandas as pd

    prefix = "lfs21_"
    fpath = lfs_dir / "LFS2020-21.dta"
    if not fpath.exists():
        print(f"  WARNING: {fpath} not found")
        return {}

    columns = ["District", "Province", "Weights", "S4C5", "S4C6",
               "S5C1", "S5C2", "S5C3", "S5C9", "S9C1", "S9C5", "S9C6"]

    print("  Reading LFS 2020-21 in chunks…")
    chunks = []
    for chunk in pd.read_stata(str(fpath), convert_categoricals=False,
                               chunksize=100000, columns=columns):
        # Map district names through crosswalk
        chunk["dk"] = chunk["District"].apply(
            lambda x: None if pd.isna(x) else apply_crosswalk(norm(str(x)))
        )
        # Drop fragments
        chunk.loc[chunk["dk"].isin(LFS_DISTRICT_CROSSWALK) &
                  chunk["dk"].map(lambda k: LFS_DISTRICT_CROSSWALK.get(k) is None), "dk"] = None
        chunks.append(chunk)

    df = pd.concat(chunks, ignore_index=True)
    df["employed"], df["unemployed"] = _lfs_status(df)
    df["division"] = _lfs_division(df["S5C9"])      # S5C7 is employment status, not industry
    _check_lfs_national(df, "2020-21")
    print(f"    {len(df):,} rows, {df['dk'].nunique()} mapped districts")

    n_poststrat = 0
    n_suppressed = 0
    out = {}
    for dk, grp in df.groupby("dk"):
        if not dk:
            continue

        n_obs = len(grp)
        d = {}

        g10 = grp[grp["S4C6"] >= 10]

        # ── Post-stratification: adjust weights by sex ratio ──
        wt_col = "Weights"
        if census_pop and dk in census_pop:
            cp = census_pop[dk]
            g10 = g10.copy()
            g10["_adj_wt"] = _poststratify_sex(
                g10, wt_col, "S4C5", cp["pop_male"], cp["pop_female"]
            )
            wt_col = "_adj_wt"
            n_poststrat += 1

        w10 = g10[wt_col].sum()
        if w10 <= 0:
            continue

        employed = g10[g10["employed"]]
        w_emp = employed[wt_col].sum()
        w_look = g10.loc[g10["unemployed"], wt_col].sum()
        w_lf = w_emp + w_look

        d[f"{prefix}employment_ratio"] = round(w_emp / w10 * 100, 2)
        d[f"{prefix}lfpr"] = round(w_lf / w10 * 100, 2)
        d[f"{prefix}unemployment_rate"] = round(w_look / w_lf * 100, 2) if w_lf else None

        # By gender (S4C5: 1=male, 2=female — NOT RSex which is respondent sex)
        for code, label in [(1, "male"), (2, "female")]:
            gs = g10[g10["S4C5"] == code]
            ws = gs[wt_col].sum()
            if ws > 0:
                emp_s = gs.loc[gs["employed"], wt_col].sum()
                look_s = gs.loc[gs["unemployed"], wt_col].sum()
                lf_s = emp_s + look_s
                d[f"{prefix}employment_ratio_{label}"] = round(emp_s / ws * 100, 2)
                d[f"{prefix}lfpr_{label}"] = round(lf_s / ws * 100, 2)

        # Youth (15-24) — subset of g10 which already has adjusted weights
        gy = g10[(g10["S4C6"] >= 15) & (g10["S4C6"] <= 24)]
        wy = gy[wt_col].sum()
        if wy > 0:
            emp_y = gy.loc[gy["employed"], wt_col].sum()
            d[f"{prefix}youth_employment_ratio"] = round(emp_y / wy * 100, 2)

        # ── Industry composition (ISIC Rev 4 division) ──
        if w_emp > 0:
            div = employed["division"]
            for name, lo, hi in (("agriculture", 1, 3), ("manufacturing", 10, 33), ("trade", 45, 47)):
                w_ind = employed.loc[div.between(lo, hi), wt_col].sum()
                d[f"{prefix}pct_{name}"] = round(w_ind / w_emp * 100, 2)

        # ── Sample-size filter ──
        _suppress_low_n(d, prefix, n_obs)
        if d.get(f"{prefix}low_n"):
            n_suppressed += 1

        out[dk] = d

    print(f"  LFS 2020-21: {len(out)} districts, {n_poststrat} post-stratified, {n_suppressed} suppressed (n<{MIN_SAMPLE_SIZE})")
    return out


# ── LFS 2024-25 ───────────────────────────────────────────────────────────

def _build_lfs25_crosswalk(lfs_dir):
    """Build two crosswalks for LFS 2024-25 district identification.

    In LFS 2024-25, PCode position III = 0 means the stratum is a whole
    division (not a district).  ~42 % of observations are coded this way —
    notably ALL of Balochistan.  For these rows, PCode alone cannot identify
    the district.

    Strategy:
      1. S4C16 value labels give every LFS district code → name (authoritative).
      2. For district-level PCode (pos 3 ≠ 0): map PCode[:3] → name via S4C16.
      3. For divisional PCode (pos 3 = 0): use Census Enumeration-Block code
         (EBCode[:3]) cross-referenced with LFS 2020-21, which has text District
         names for every observation.

    Returns: (pd3_xwalk, eb_xwalk)
      pd3_xwalk: {str 3-digit code → norm name or None}  (district-level)
      eb_xwalk:  {(int province, str eb3) → norm name or None}  (via Census EB)
    """
    import pandas as pd

    fpath_21 = lfs_dir / "LFS2020-21.dta"
    fpath_25 = lfs_dir / "LFS 2024-25.sav web.dta"

    # ── S4C16 value labels from 2024-25 (authoritative district codes) ──
    with pd.io.stata.StataReader(str(fpath_25)) as reader:
        value_labels = reader.value_labels()
    s4c16 = value_labels.get("S4C16", {})
    lfs25_code_to_name = {k: v.strip().upper() for k, v in s4c16.items() if k < 900}

    # ── pd3_xwalk: PCode[:3] → normalised GeoJSON name ──
    pd3_xwalk = {}
    for code, name in lfs25_code_to_name.items():
        code_str = str(code)
        geo = apply_crosswalk(norm(name))
        if geo:
            pd3_xwalk[code_str] = geo

    mapped_pd3 = sum(1 for v in pd3_xwalk.values() if v)
    print(f"  LFS 2024-25 pd3 crosswalk: {mapped_pd3} codes → GeoJSON names")

    # ── Census EB mapping from LFS 2020-21 ──
    # In 2020-21, every obs has text District + EBCode.  Build
    # (province, EBCode[:3]) → district_name from that data.
    census_eb_to_dist = {}  # (int prov, str eb3) → UPPER district name
    for chunk in pd.read_stata(str(fpath_21), convert_categoricals=False,
                               chunksize=100000,
                               columns=["Province", "EBCode", "District"]):
        valid = chunk[chunk["EBCode"].notna() & chunk["District"].notna()
                      & chunk["Province"].notna()]
        for _, row in valid.iterrows():
            prov = int(row["Province"])
            eb3 = str(int(row["EBCode"]))[:3]
            dist = row["District"].strip().upper()
            key = (prov, eb3)
            if key not in census_eb_to_dist:
                census_eb_to_dist[key] = dist
            elif census_eb_to_dist[key] != dist:
                census_eb_to_dist[key] = None  # ambiguous → drop
    census_eb_to_dist = {k: v for k, v in census_eb_to_dist.items() if v}

    # Bridge census district names → S4C16 codes → GeoJSON names
    name_to_lfs25 = {}
    for code, name in lfs25_code_to_name.items():
        name_to_lfs25[name] = code
    # Manual fixes for spelling differences between 2020-21 and 2024-25
    _NAME_FIXES = {
        "DERA GHAZI KHAN": 281,
        "DERA ISMAIL KHAN": 171,
        "KAMBAR SHAHDAD KOT": 315,
        "TANDO MUHAMMAD KHAN": 335,
        "KACHHI": 451,
        "KECH": 471,
        "SHAHEED SIKANDAR ABAD": 466,  # now SURAB
        "BAHAWALNAGAR": 292,
    }

    eb_xwalk = {}  # (int prov, str eb3) → norm GeoJSON name
    for (prov, eb3), census_name in census_eb_to_dist.items():
        lfs_code = None
        if census_name in name_to_lfs25:
            lfs_code = name_to_lfs25[census_name]
        elif census_name in _NAME_FIXES:
            lfs_code = _NAME_FIXES[census_name]
        else:
            # Try partial match
            for lfs_name, lfs_c in name_to_lfs25.items():
                if census_name.replace(" ", "") == lfs_name.replace(" ", "").replace(".", "").replace("/", ""):
                    lfs_code = lfs_c
                    break
        if lfs_code and str(lfs_code) in pd3_xwalk:
            eb_xwalk[(prov, eb3)] = pd3_xwalk[str(lfs_code)]

    print(f"  LFS 2024-25 Census-EB crosswalk: {len(eb_xwalk)} (prov,EB[:3]) → GeoJSON")
    return pd3_xwalk, eb_xwalk


def load_lfs_2025(lfs_dir, census_pop=None):
    """Aggregate LFS 2024-25 microdata to district-level labour indicators.

    Employment and unemployment: see _lfs_status(), the same for both rounds.

    Industry (ISIC Rev 4, column S5C13): division 01-03 = Agriculture,
      10-33 = Manufacturing, 45-47 = Wholesale & Retail Trade.

    District identification uses TWO methods:
      - PCode[:3] for district-level strata (position 3 ≠ 0)
      - Census EBCode[:3] for divisional strata (position 3 = 0)

    Post-stratification: if census_pop is provided, reweights by sex ratio.
    Minimum sample-size: districts with < MIN_SAMPLE_SIZE obs are suppressed.

    Returns: { norm_district: { lfs25_*: value, … } }
    """
    import pandas as pd

    prefix = "lfs25_"
    fpath = lfs_dir / "LFS 2024-25.sav web.dta"
    if not fpath.exists():
        print(f"  WARNING: {fpath} not found")
        return {}

    pd3_xwalk, eb_xwalk = _build_lfs25_crosswalk(lfs_dir)

    columns = ["PCode", "EBCode", "Province", "Weights", "S4C5", "S4C6",
               "S5C1", "S5C2", "S5C3", "S5C4", "S9C1", "S9C5", "S9C6", "S5C13"]

    print("  Reading LFS 2024-25 in chunks…")
    chunks, everyone = [], []
    for chunk in pd.read_stata(str(fpath), convert_categoricals=False,
                               chunksize=100000, columns=columns):
        chunk = chunk.copy()
        chunk["employed"], chunk["unemployed"] = _lfs_status(chunk)
        chunk["division"] = _lfs_division(chunk["S5C13"])
        everyone.append(chunk[["Weights", "S4C5", "S4C6", "employed", "unemployed", "division"]])
        chunk["pd3"] = chunk["PCode"].astype(str).str[:3]
        is_div = chunk["pd3"].str.endswith("0")

        # District-level: map via PCode[:3]
        chunk.loc[~is_div, "dk"] = chunk.loc[~is_div, "pd3"].map(pd3_xwalk)

        # Divisional-level: map via (Province, EBCode[:3])
        div_mask = is_div & chunk["EBCode"].notna() & chunk["Province"].notna()
        if div_mask.any():
            div_rows = chunk.loc[div_mask]
            eb3 = div_rows["EBCode"].astype(int).astype(str).str[:3]
            prov = div_rows["Province"].astype(int)
            chunk.loc[div_mask, "dk"] = [
                eb_xwalk.get((p, e)) for p, e in zip(prov, eb3)
            ]

        # Drop unmapped rows
        chunk = chunk[chunk["dk"].notna()]
        chunks.append(chunk)

    # before the rows without a district go, which PBS's totals include
    _check_lfs_national(pd.concat(everyone, ignore_index=True), "2024-25")
    df = pd.concat(chunks, ignore_index=True)
    print(f"    {len(df):,} rows, {df['dk'].nunique()} mapped districts")

    n_poststrat = 0
    n_suppressed = 0
    out = {}
    for dk, grp in df.groupby("dk"):
        if not dk:
            continue

        n_obs = len(grp)
        d = {}

        # Age 10+ population for denominator
        g10 = grp[grp["S4C6"] >= 10]

        # ── Post-stratification: adjust weights by sex ratio ──
        wt_col = "Weights"
        if census_pop and dk in census_pop:
            cp = census_pop[dk]
            g10 = g10.copy()
            g10["_adj_wt"] = _poststratify_sex(
                g10, wt_col, "S4C5", cp["pop_male"], cp["pop_female"]
            )
            wt_col = "_adj_wt"
            n_poststrat += 1

        w10 = g10[wt_col].sum()
        if w10 <= 0:
            continue

        employed = g10[g10["employed"]]
        w_emp = employed[wt_col].sum()
        w_look = g10.loc[g10["unemployed"], wt_col].sum()
        w_lf = w_emp + w_look

        d[f"{prefix}employment_ratio"] = round(w_emp / w10 * 100, 2)
        d[f"{prefix}lfpr"] = round(w_lf / w10 * 100, 2)
        d[f"{prefix}unemployment_rate"] = round(w_look / w_lf * 100, 2) if w_lf else None

        # ── By gender ──
        for code, label in [(1, "male"), (2, "female")]:
            gs = g10[g10["S4C5"] == code]
            ws = gs[wt_col].sum()
            if ws > 0:
                emp_s = gs.loc[gs["employed"], wt_col].sum()
                look_s = gs.loc[gs["unemployed"], wt_col].sum()
                lf_s = emp_s + look_s
                d[f"{prefix}employment_ratio_{label}"] = round(emp_s / ws * 100, 2)
                d[f"{prefix}lfpr_{label}"] = round(lf_s / ws * 100, 2)

        # ── Youth (15-24) — subset of g10 which already has adjusted weights ──
        gy = g10[(g10["S4C6"] >= 15) & (g10["S4C6"] <= 24)]
        wy = gy[wt_col].sum()
        if wy > 0:
            emp_y = gy.loc[gy["employed"], wt_col].sum()
            d[f"{prefix}youth_employment_ratio"] = round(emp_y / wy * 100, 2)

        # ── Industry composition (ISIC Rev 4 division) ──
        if w_emp > 0:
            div = employed["division"]
            for name, lo, hi in (("agriculture", 1, 3), ("manufacturing", 10, 33), ("trade", 45, 47)):
                w_ind = employed.loc[div.between(lo, hi), wt_col].sum()
                d[f"{prefix}pct_{name}"] = round(w_ind / w_emp * 100, 2)

        # ── Sample-size filter ──
        _suppress_low_n(d, prefix, n_obs)
        if d.get(f"{prefix}low_n"):
            n_suppressed += 1

        out[dk] = d

    print(f"  LFS 2024-25: {len(out)} districts, {n_poststrat} post-stratified, {n_suppressed} suppressed (n<{MIN_SAMPLE_SIZE})")
    return out


# ── HIES 2024-25 ──────────────────────────────────────────────────────────

# HIES 2024-25 P-code: 8 digits = province(1) + district-or-division(2) +
# stratum(1) + PSU(4).  The first FOUR digits identify the sampling stratum.
#
# Position IV is the STRATUM, not a district serial:
#     1 = rural  → positions II-III identify a DISTRICT
#     2 = urban  → positions II-III identify a DIVISION only
#
# So `2721` is rural Multan, while `2702` is the whole urban stratum of Multan
# division (Vehari, Multan, Lodhran and Khanewal together).  HIES 2024-25 carries
# NO district identifier for urban households.  That is a property of the survey
# and cannot be recovered by a better crosswalk, so urban codes are suppressed
# rather than guessed at.
#
# The mapping is read from PBS's own coding scheme rather than reconstructed.
# Previously this file rebuilt it from a hand-written division→district ordering,
# which was off by one position on every rural district and collapsed each
# division's entire urban stratum onto whichever district happened to be listed
# first.  An audit against the 158 P-code prefixes present in weight.dta found 5
# correct and 153 wrong, covering about 97 per cent of households.

_HIES_CODING_SCHEME = "Coding-HIES-2024-25.xls"
_HIES_CROSSWALK_CSV = "hies2425_pcode_district_crosswalk.csv"

# Scheme spellings that differ from the GeoJSON keys, after norm().
_HIES_NAME_FIXES = {
    "bonair": "buner", "manshera": "mansehra", "tor garh": "tor ghar",
    "charsada": "charsadda", "nowsehra": "nowshera", "d i khan": "dera ismail khan",
    "jehlum": "jhelum", "bhakhar": "bhakkar", "t t singh": "toba tek singh",
    "mandi bahuddin": "mandi bahauddin", "d g khan": "dera ghazi khan",
    "muzaffar garh": "muzaffargarh", "mir pur khas": "mirpurkhas",
    "nawabshah": "shaheed benazirabad", "nowshero feroze": "naushehro feroze",
    "pakpatten": "pakpattan", "shahdadkot": "kambar shahdadkot",
    "korangi district": "korangi", "khyber": "khyber agency",
    "mohmand": "mohmand agency", "kurram": "kurram agency",
    "orakzai": "orakzai agency", "bajaur": "bajaur agency",
    "north waziristan": "north waziristan agency",
    "south waziristan": "south waziristan agency",
    "pishine": "pishin", "qilla abdullah": "killa abdullah",
    "qilla saifullah": "killa saifullah", "musa khel": "musakhail",
    "chaghai": "chaghi", "sibbi": "sibi", "bolan kachhi": "kachhi",
    "ketch turbat": "kech", "gwader": "gwadar", "panjgoor": "panjgur",
    "biltistan": "skardu", "kaharmang": "kharmang", "nager": "nagar",
    "rawalakot ponch": "poonch", "sudhnoti": "sudhnutti",
}


def _read_hies_scheme(hies_dir):
    """Parse PBS's HIES 2024-25 coding scheme into division rosters.

    Returns { (province, division, stratum): [district names, in scheme order] }
    where stratum is 1 for rural and 2 for urban.
    """
    from pathlib import Path

    hies_dir = Path(hies_dir)
    xls = hies_dir / _HIES_CODING_SCHEME
    if not xls.exists():
        raise FileNotFoundError(
            f"HIES coding scheme not found at {xls}. Refusing to guess the "
            "district crosswalk; the previous hand-written one was wrong for "
            "about 97 per cent of households."
        )
    import xlrd

    rosters, seen = {}, {}
    book = xlrd.open_workbook(str(xls))
    for sheet in book.sheets():
        for r in range(2, sheet.nrows):
            row = [str(c.value).strip() for c in sheet.row(r)]
            if len(row) < 8 or not re.match(r"^\d{4}qi$", row[7]):
                continue
            code = row[7][:4]
            prov, div, stratum = int(code[0]), int(code[1]), int(code[3])
            name = (row[2] or row[1]).strip()
            if not name:
                continue
            key = (prov, div, stratum)
            roster = rosters.setdefault(key, [])
            if name.lower() not in seen.setdefault(key, set()):
                seen[key].add(name.lower())
                roster.append(name)
    return rosters


def _build_hies_crosswalk(hies_dir):
    """Build HIES 2024-25 P-code prefix → normalised GeoJSON district key.

    The P-code is province(1) + division(1) + district(1) + stratum(1) + PSU(4),
    so the first four digits identify the sampling stratum.  Position III is the
    district's serial position within its division and position IV is the
    stratum, 1 for rural and 2 for urban.

    A serial of 0 means the stratum does not resolve to a district.  Every urban
    stratum in the country is coded that way, as are the rural strata of
    Balochistan, Gilgit-Baltistan and Azad Kashmir.  Those households are
    dropped rather than assigned, because HIES 2024-25 simply does not record
    which district they are in.

    Where the scheme prints explicit serials — KP, Punjab, Sindh and ICT — the
    serial matches the district's position in that division's listing.  The
    microdata additionally carries non-zero serials for Balochistan, GB and AJK,
    which the scheme leaves at 0; those are resolved by extending the same rule
    and are reported separately so they can be suppressed if that inference is
    not wanted.
    """
    rosters = _read_hies_scheme(hies_dir)
    xwalk, inferred = {}, set()

    for (prov, div, stratum), roster in rosters.items():
        for serial, raw in enumerate(roster, start=1):
            code = prov * 1000 + div * 100 + serial * 10 + stratum
            key = norm(raw)
            key = _HIES_NAME_FIXES.get(key, key)
            resolved = apply_crosswalk(key)
            if stratum != 1:
                continue
            xwalk.setdefault(code, resolved)
            if len(roster) > 1 and prov >= 4:
                inferred.add(code)

        # The stratum's own division-level code, serial 0: not assignable.
        xwalk[prov * 1000 + div * 100 + stratum] = None

    # Divisions created after the coding scheme was written are not in it and
    # are deliberately left unmapped rather than guessed at.  As of the 2024-25
    # microdata these are Balochistan division 7 (Rakhshan: Kharan, Washuk,
    # Chagai, Nushki, est. 2017) and division 8 (Loralai: Loralai, Barkhan,
    # Musakhail, Duki, est. 2021), plus KP serials 1191 (probably Upper Chitral)
    # and 1271/1281/1291 (probably the three Kohistans).  Together about 730
    # households, 2.4 per cent of the sample.  Districts reached only through
    # those codes will carry no HIES fields, which is the intended failure.
    n = sum(1 for v in xwalk.values() if v)
    print(f"  HIES crosswalk: {n} rural district strata mapped "
          f"({len(inferred)} by extending the serial rule to Balochistan/GB/AJK); "
          f"urban strata carry no district identifier and are dropped")
    return xwalk


def load_hies(hies_dir, census_pop=None):
    """Aggregate HIES 2024-25 to district-level household welfare indicators.

    Reads consumption expenditure, FIES food insecurity, water/sanitation,
    housing characteristics, and roster data.  Joins on weight file for
    population-representative estimates.

    Post-stratification: if census_pop is provided, calibrates household
    weights so that weighted household counts scale proportionally to
    2023 census population totals per district.

    Minimum sample-size: districts with < MIN_SAMPLE_SIZE households
    have all indicators suppressed (set to None) with a low_n flag.

    Returns: { norm_district: { hies_*: value, … } }
    """
    import pandas as pd
    import numpy as np

    prefix = "hies_"
    xwalk = _build_hies_crosswalk(hies_dir)

    # ── Load weights ──
    w = pd.read_stata(str(hies_dir / "weight.dta"), convert_categoricals=False)
    w["dist_code"] = w["prcode"].astype(str).str[:4].astype(int)
    w["dk"] = w["dist_code"].map(xwalk)
    _unknown = sorted(c for c in w["dist_code"].unique() if c not in xwalk)
    if _unknown:
        print(f"  ⚠ HIES: {len(_unknown)} strata present in the data but absent "
              f"from the coding scheme, dropped: {_unknown}")

    # ── Diagnostic: show all district codes and mapping status ──
    all_codes = sorted(w["dist_code"].unique())
    unmapped = [c for c in all_codes if c not in xwalk]
    mapped_none = [c for c in all_codes if xwalk.get(c) is None and c in xwalk]
    print(f"  HIES district codes found: {len(all_codes)}")
    if unmapped:
        print(f"  ⚠ UNMAPPED codes (not in crosswalk): {unmapped}")
    if mapped_none:
        print(f"  ⚠ Codes mapped to None (skipped): {mapped_none}")
    # Show per-division summary
    div_counts = {}
    for c in all_codes:
        div = c // 100
        div_counts.setdefault(div, []).append(c)
    for div in sorted(div_counts):
        codes = div_counts[div]
        names = [xwalk.get(c, '???') for c in codes]
        print(f"    Div {div}: codes {codes} → {names}")

    # ── Roster: household size ──
    roster = pd.read_stata(str(hies_dir / "plist_roster.dta"), convert_categoricals=False,
                           columns=["prcode", "hhno", "weight"])
    roster["dist_code"] = roster["prcode"].astype(str).str[:4].astype(int)
    roster["dk"] = roster["dist_code"].map(xwalk)
    hh_size = roster.groupby(["prcode", "hhno"]).size().reset_index(name="hh_size")
    hh_size["dist_code"] = hh_size["prcode"].astype(str).str[:4].astype(int)
    hh_size["dk"] = hh_size["dist_code"].map(xwalk)

    # ── Consumption expenditure ──
    # Section 6 records four value columns per item, all of which are consumption:
    #   v1 paid & consumed, v2 wages/salaries in kind, v3 own produced & consumed,
    #   v4 received as assistance/gift/dowry/inheritance.
    # Reading v1 alone drops in-kind and own-produced consumption, which is
    # concentrated in rural and farming households.
    VCOLS = ["v1", "v2", "v3", "v4"]
    exp = pd.read_stata(str(hies_dir / "sec_6a_consum_exp.dta"), convert_categoricals=False,
                        columns=["prcode", "hhno", "itc"] + VCOLS)
    exp["dist_code"] = exp["prcode"].astype(str).str[:4].astype(int)
    exp["dk"] = exp["dist_code"].map(xwalk)
    exp["value"] = exp[VCOLS].fillna(0).sum(axis=1)

    # itc < 10000 are PBS's section totals; itc >= 10000 are COICOP items.
    # The five section totals partition the item rows exactly (household-level
    # ratio of their sum to the item sum has median 1.000), so they must never
    # be summed alongside the items, and 1000 is not "food": it is 2.2 per cent
    # of the total, whereas COICOP division 01 is the food block.
    _SECTION_TOTALS = [1000, 2000, 4000, 5000, 6000]
    blocks = (exp[exp["itc"].isin(_SECTION_TOTALS)]
              .pivot_table(index=["prcode", "hhno"], columns="itc", values="value", aggfunc="sum")
              .reindex(columns=_SECTION_TOTALS).fillna(0).reset_index())
    blocks.columns = ["prcode", "hhno"] + [f"exp_block_{c}" for c in _SECTION_TOTALS]

    items = exp[exp["itc"] >= 10000].copy()
    items["coicop"] = items["itc"] // 10000
    food = (items[items["coicop"] == 1].groupby(["prcode", "hhno"])["value"]
            .sum().reset_index(name="food_raw"))
    all_items = (items.groupby(["prcode", "hhno"])["value"]
                 .sum().reset_index(name="items_raw"))

    hh_exp = blocks.merge(all_items, on=["prcode", "hhno"], how="outer")
    hh_exp = hh_exp.merge(food, on=["prcode", "hhno"], how="left")
    hh_exp = hh_exp.merge(hh_size[["prcode", "hhno", "hh_size", "dk"]], on=["prcode", "hhno"], how="left")
    hh_exp = hh_exp.merge(w[["prcode", "weight"]], on="prcode", how="left")
    for c in [f"exp_block_{c}" for c in _SECTION_TOTALS] + ["items_raw", "food_raw"]:
        hh_exp[c] = hh_exp[c].fillna(0)

    # Recall periods, recovered from the microdata and validated against PBS.
    #
    # The five section totals map one-to-one onto the questionnaire's parts.
    # 4000 equals the Part C item sum in 99.9 per cent of households and 6000
    # equals Part E in 100 per cent; 5000 is Part D. Blocks 1000 and 2000 are
    # Parts A and B, and the wheat-flour item (itc 11102, Rs 110/kg) settles
    # which is which: median 6.0 kg per person, which is 12.9 kg per person per
    # month on a fortnightly reading against a national average near 10.3, but
    # only 6.0 on a monthly one, i.e. households buying 40 per cent less atta
    # than they eat. So 1000 is Part A, fortnightly.
    #
    #   Part A  block 1000  fortnightly food          x2
    #   Part B  block 2000  monthly non-durable       x1
    #   Part C  block 4000  monthly non-durable       x1
    #   Part D  block 5000  yearly non-durable        /12
    #   Part E  block 6000  yearly durable            /12
    #
    # Validated against HIES 2024-25 Report tables 3.6.A and 3.6.B: monthly
    # household total 79,808 v 79,150 published, per capita 13,300 v 13,240,
    # urban 96,827 v 95,533, rural 68,115 v 67,894. All within 1.4 per cent.
    _RECALL = {1000: 2.0, 2000: 1.0, 4000: 1.0, 5000: 1 / 12, 6000: 1 / 12}
    hh_exp["total_monthly"] = sum(
        hh_exp[f"exp_block_{c}"] * f for c, f in _RECALL.items())
    hh_exp["per_capita_monthly"] = (
        hh_exp["total_monthly"] / hh_exp["hh_size"].clip(lower=1))

    # Food share stays withheld. COICOP-01 items are spread across blocks with
    # different recall periods, and only 177 of 285 item codes can be assigned
    # to a block by the feasibility argument above, so the share swings between
    # 6 and 48 per cent on how the remaining 108 are treated. Needs PBS's item
    # master or a clean extraction of the Part A page of the female
    # questionnaire, whose table does not yield to text extraction.

    # ── FIES food insecurity (8 questions, yes=1) ──
    fies = pd.read_stata(str(hies_dir / "sec_05m4_fies.dta"), convert_categoricals=False,
                         columns=["prcode", "hhno", "q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8"])
    fies["dist_code"] = fies["prcode"].astype(str).str[:4].astype(int)
    fies["dk"] = fies["dist_code"].map(xwalk)
    fies = fies.merge(w[["prcode", "weight"]], on="prcode", how="left")
    # FIES raw score = count of "yes" (1) answers out of 8
    for q in ["q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8"]:
        fies[q] = (fies[q] == 1).astype(int)
    fies["fies_score"] = fies[["q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8"]].sum(axis=1)
    # Moderate-or-severe insecurity: score >= 4 (standard threshold)
    fies["food_insecure"] = (fies["fies_score"] >= 4).astype(int)

    # ── Water source ──
    ws = pd.read_stata(str(hies_dir / "sec_05m2_watersanitation.dta"), convert_categoricals=False,
                       columns=["prcode", "hhno", "s5m2q01"])
    ws["dist_code"] = ws["prcode"].astype(str).str[:4].astype(int)
    ws["dk"] = ws["dist_code"].map(xwalk)
    ws = ws.merge(w[["prcode", "weight"]], on="prcode", how="left")
    ws["piped_water"] = ws["s5m2q01"].isin([1, 8]).astype(int)  # 1=piped water, 8=piped/public tap/standpipe

    # ── Housing: electricity ──
    housing = pd.read_stata(str(hies_dir / "sec_05m1_housingchar.dta"), convert_categoricals=False,
                            columns=["prcode", "hhno", "s5m1q01", "s5m1q10"])
    housing["dist_code"] = housing["prcode"].astype(str).str[:4].astype(int)
    housing["dk"] = housing["dist_code"].map(xwalk)
    housing = housing.merge(w[["prcode", "weight"]], on="prcode", how="left")
    # Electricity from main grid (1) or grid+solar (2)
    housing["has_electricity"] = housing["s5m1q10"].isin([1, 2]).astype(int)
    # Owner-occupied (1 or 2)
    housing["owner_occupied"] = housing["s5m1q01"].isin([1, 2]).astype(int)

    # ── Post-stratification: compute district-level calibration factors ──
    # For HIES (household-level), we calibrate so weighted household counts
    # scale proportionally to census population per district.
    hies_cal = {}  # dk → calibration factor
    if census_pop:
        # Compute weighted population per district from roster
        for dk_val in roster["dk"].dropna().unique():
            if not dk_val or dk_val not in census_pop:
                continue
            dk_roster = roster[roster["dk"] == dk_val]
            w_pop = dk_roster["weight"].sum()
            if w_pop > 0:
                census_total = census_pop[dk_val]["pop_total"]
                hies_cal[dk_val] = census_total / w_pop
        print(f"  HIES post-stratification: {len(hies_cal)} districts calibrated to census pop")

    # ── Aggregate to district ──
    print("  Aggregating HIES to district level…")
    n_suppressed = 0
    out = {}

    for dk in set(hh_exp["dk"].dropna().unique()) | set(fies["dk"].dropna().unique()):
        if not dk:
            continue
        # Every HIES 2024-25 district estimate is now rural-only, because the
        # survey has no urban district identifier.  Districts that are entirely
        # urban (Lahore, the Karachi cores, urban Islamabad) return nothing at
        # all, which is correct.  The flag travels with the data so that no
        # consumer mistakes these for whole-district figures.
        d = {f"{prefix}coverage": "rural_only"}

        # Count households for sample-size check
        n_hh = len(hh_exp[hh_exp["dk"] == dk])

        # Calibration factor for this district (1.0 if not available)
        cal = hies_cal.get(dk, 1.0)

        # Expenditure
        de = hh_exp[hh_exp["dk"] == dk]
        if len(de) > 0:
            wt = de["weight"].fillna(1) * cal
            # Withheld pending the recall-period work described above.  Emitted
            # as None so downstream consumers see a gap rather than a number.
            d[f"{prefix}median_monthly_percapita"] = round(de["per_capita_monthly"].median(), 0)
            d[f"{prefix}mean_monthly_percapita"] = round(
                (de["per_capita_monthly"] * wt).sum() / wt.sum(), 0)
            d[f"{prefix}mean_monthly_household"] = round(
                (de["total_monthly"] * wt).sum() / wt.sum(), 0)
            d[f"{prefix}food_share"] = None
            d[f"{prefix}consumption_basis"] = "block_recall_validated"
            # Raw section totals, in the survey's own units, for the rebuild.
            for c in _SECTION_TOTALS:
                col = f"exp_block_{c}"
                d[f"{prefix}{col}"] = round((de[col] * wt).sum() / wt.sum(), 0)
            d[f"{prefix}exp_items_total"] = round((de["items_raw"] * wt).sum() / wt.sum(), 0)
            d[f"{prefix}exp_items_food_coicop01"] = round((de["food_raw"] * wt).sum() / wt.sum(), 0)
            d[f"{prefix}avg_hh_size"] = round((de["hh_size"] * wt).sum() / wt.sum(), 1)

        # FIES
        df_fies = fies[fies["dk"] == dk]
        if len(df_fies) > 0:
            wt = df_fies["weight"].fillna(1) * cal
            d[f"{prefix}food_insecurity_pct"] = round(
                (df_fies["food_insecure"] * wt).sum() / wt.sum() * 100, 1)
            d[f"{prefix}avg_fies_score"] = round(
                (df_fies["fies_score"] * wt).sum() / wt.sum(), 1)

        # Water
        dw = ws[ws["dk"] == dk]
        if len(dw) > 0:
            wt = dw["weight"].fillna(1) * cal
            d[f"{prefix}pct_piped_water"] = round(
                (dw["piped_water"] * wt).sum() / wt.sum() * 100, 1)

        # Housing
        dh = housing[housing["dk"] == dk]
        if len(dh) > 0:
            wt = dh["weight"].fillna(1) * cal
            d[f"{prefix}pct_electricity"] = round(
                (dh["has_electricity"] * wt).sum() / wt.sum() * 100, 1)
            d[f"{prefix}pct_owner_occupied"] = round(
                (dh["owner_occupied"] * wt).sum() / wt.sum() * 100, 1)

        if d:
            # ── Sample-size filter ──
            _suppress_low_n(d, prefix, n_hh)
            if d.get(f"{prefix}low_n"):
                n_suppressed += 1

            # Use accumulate for merged districts (Karachi, Kohistan, etc.)
            if dk in _MERGED_DISTRICTS:
                accumulate(out, dk, d)
            else:
                out[dk] = d

    # Recompute per-capita for merged districts (averages, not sums)
    # The accumulate() function sums all fields, which is wrong for rates/averages.
    # For merged districts, the rates from the LAST sub-district will dominate via
    # the accumulate logic. Since these are weighted averages already, just keep them.

    print(f"  HIES 2024-25: {len(out)} districts, {n_suppressed} suppressed (n<{MIN_SAMPLE_SIZE})")
    return out


# ── HIES ICT & Digital Access ────────────────────────────────────────────────

def load_hies_ict(hies_dir, census_pop=None):
    """Aggregate HIES 2024-25 sec_02c ICT data to district-level indicators.

    Individual-level (161K rows). Key variables:
      s2cq01: phone ownership (smart phone / mobile / none / both)
      s2cq03: computer access (none / laptop / desktop / tablet)
      s2cq05: internet use (yes / no)
      s2cq08: internet frequency (daily / weekly / monthly)
      s2cq15: mobile money (no / bank account / easypaisa-jazzcash / both)

    Returns: { norm_district: { hies_ict_*: value, … } }
    """
    import pandas as pd

    prefix = "hies_ict_"
    xwalk = _build_hies_crosswalk(hies_dir)

    # Load weights
    w = pd.read_stata(str(hies_dir / "weight.dta"), convert_categoricals=False)
    w["dist_code"] = w["prcode"].astype(str).str[:4].astype(int)

    # Load ICT section
    cols_needed = ["prcode", "hhno", "idc", "s2cq01", "s2cq03", "s2cq05", "s2cq08", "s2cq15"]
    ict = pd.read_stata(str(hies_dir / "sec_02c_ict.dta"), convert_categoricals=False,
                        columns=cols_needed)
    ict["dist_code"] = ict["prcode"].astype(str).str[:4].astype(int)
    ict["dk"] = ict["dist_code"].map(xwalk)
    ict = ict.merge(w[["prcode", "weight"]], on="prcode", how="left")

    # Post-stratification
    hies_cal = {}
    if census_pop:
        roster = pd.read_stata(str(hies_dir / "plist_roster.dta"), convert_categoricals=False,
                               columns=["prcode", "weight"])
        roster["dist_code"] = roster["prcode"].astype(str).str[:4].astype(int)
        roster["dk"] = roster["dist_code"].map(xwalk)
        for dk_val in roster["dk"].dropna().unique():
            if not dk_val or dk_val not in census_pop:
                continue
            w_pop = roster[roster["dk"] == dk_val]["weight"].sum()
            if w_pop > 0:
                hies_cal[dk_val] = census_pop[dk_val]["pop_total"] / w_pop

    out = {}
    n_suppressed = 0

    for dk, grp in ict.groupby("dk"):
        if not dk:
            continue
        n_obs = len(grp)
        cal = hies_cal.get(dk, 1.0)
        wt = grp["weight"].fillna(1) * cal
        wtot = wt.sum()
        if wtot <= 0:
            continue

        d = {}
        # Smartphone ownership: s2cq01: 1=mobile, 2=smart phone, 3=both, 4=none
        smartphone = wt[grp["s2cq01"].isin([2, 3])].sum()
        d[f"{prefix}pct_smartphone"] = round(smartphone / wtot * 100, 1)

        # Any mobile phone: s2cq01 in (1=mobile, 2=smart, 3=both)
        any_mobile = wt[grp["s2cq01"].isin([1, 2, 3])].sum()
        d[f"{prefix}pct_any_mobile"] = round(any_mobile / wtot * 100, 1)

        # Computer access: s2cq03: 1=desktop, 2=laptop, 3=tablet, 4=none
        has_computer = wt[grp["s2cq03"].isin([1, 2, 3])].sum()
        d[f"{prefix}pct_computer"] = round(has_computer / wtot * 100, 1)

        # Internet use: s2cq05 == 1 (yes)
        internet_user = wt[grp["s2cq05"] == 1].sum()
        d[f"{prefix}pct_internet_user"] = round(internet_user / wtot * 100, 1)

        # Daily internet: s2cq08 == 1 (at least once a day)
        daily = wt[grp["s2cq08"] == 1].sum()
        d[f"{prefix}pct_daily_internet"] = round(daily / wtot * 100, 1)

        # Mobile money / digital finance: s2cq15: 1=bank, 2=easypaisa, 3=both, 4=no
        digital_finance = wt[grp["s2cq15"].isin([1, 2, 3])].sum()
        d[f"{prefix}pct_digital_finance"] = round(digital_finance / wtot * 100, 1)

        _suppress_low_n(d, prefix, n_obs)
        if d.get(f"{prefix}low_n"):
            n_suppressed += 1

        if dk in _MERGED_DISTRICTS:
            accumulate(out, dk, d)
        else:
            out[dk] = d

    print(f"  HIES ICT: {len(out)} districts, {n_suppressed} suppressed (n<{MIN_SAMPLE_SIZE})")
    return out


# ── HIES Housing Quality ─────────────────────────────────────────────────────

def load_hies_housing_quality(hies_dir, census_pop=None):
    """Aggregate HIES 2024-25 sec_05m1 housing materials to district-level.

    HH-level (30K rows). Variables:
      s5m1q04: number of rooms
      s5m1q05: floor material (1=earth, 2=cement, 3=ceramic, 4=brick, 5=dung, 6=parquet)
      s5m1q06: roof material (1=metal/tin, 2=RCC/RBC, 3=wood/bamboo, 4=iron/cement sheets)
      s5m1q07: wall material (1=burnt bricks, 2=raw bricks/mud, 3=stone, 4=wood/bamboo)

    Returns: { norm_district: { hies_hq_*: value, … } }
    """
    import pandas as pd

    prefix = "hies_hq_"
    xwalk = _build_hies_crosswalk(hies_dir)

    w = pd.read_stata(str(hies_dir / "weight.dta"), convert_categoricals=False)
    w["dist_code"] = w["prcode"].astype(str).str[:4].astype(int)

    cols = ["prcode", "hhno", "s5m1q04", "s5m1q05", "s5m1q06", "s5m1q07"]
    h = pd.read_stata(str(hies_dir / "sec_05m1_housingchar.dta"), convert_categoricals=False,
                      columns=cols)
    h["dist_code"] = h["prcode"].astype(str).str[:4].astype(int)
    h["dk"] = h["dist_code"].map(xwalk)
    h = h.merge(w[["prcode", "weight"]], on="prcode", how="left")

    # Post-stratification (reuse roster)
    hies_cal = {}
    if census_pop:
        roster = pd.read_stata(str(hies_dir / "plist_roster.dta"), convert_categoricals=False,
                               columns=["prcode", "weight"])
        roster["dist_code"] = roster["prcode"].astype(str).str[:4].astype(int)
        roster["dk"] = roster["dist_code"].map(xwalk)
        for dk_val in roster["dk"].dropna().unique():
            if not dk_val or dk_val not in census_pop:
                continue
            w_pop = roster[roster["dk"] == dk_val]["weight"].sum()
            if w_pop > 0:
                hies_cal[dk_val] = census_pop[dk_val]["pop_total"] / w_pop

    out = {}
    n_suppressed = 0

    for dk, grp in h.groupby("dk"):
        if not dk:
            continue
        n_obs = len(grp)
        cal = hies_cal.get(dk, 1.0)
        wt = grp["weight"].fillna(1) * cal
        wtot = wt.sum()
        if wtot <= 0:
            continue

        d = {}
        # Average rooms
        d[f"{prefix}avg_rooms"] = round((grp["s5m1q04"] * wt).sum() / wtot, 1)

        # s5m1q05: 1=earth, 2=dung, 3=ceramic, 4=parquet, 5=cement, 6=brick, 7=other
        # s5m1q06: 1=RCC/RBC, 2=wood, 3=iron sheets, 4=metal/tin, 5=other
        # s5m1q07: 1=burnt brick, 2=raw brick/mud, 3=wood, 4=plywood, 5=stone, 6=other

        # Pucca floor (cement=5, ceramic=3, parquet=4)
        pucca_floor = wt[grp["s5m1q05"].isin([3, 4, 5])].sum()
        d[f"{prefix}pct_pucca_floor"] = round(pucca_floor / wtot * 100, 1)

        # RCC/RBC roof (strong roof: 1=RCC/RBC)
        rcc_roof = wt[grp["s5m1q06"] == 1].sum()
        d[f"{prefix}pct_rcc_roof"] = round(rcc_roof / wtot * 100, 1)

        # Burnt brick walls (1=burnt bricks/block)
        brick_walls = wt[grp["s5m1q07"] == 1].sum()
        d[f"{prefix}pct_brick_walls"] = round(brick_walls / wtot * 100, 1)

        # Composite "pucca" housing: all three (pucca floor + RCC roof + brick walls)
        pucca_all = wt[
            grp["s5m1q05"].isin([3, 4, 5]) &
            (grp["s5m1q06"] == 1) &
            (grp["s5m1q07"] == 1)
        ].sum()
        d[f"{prefix}pct_pucca_house"] = round(pucca_all / wtot * 100, 1)

        # Katcha (earth/dung floor + raw brick/mud or wood walls)
        katcha = wt[
            grp["s5m1q05"].isin([1, 2]) &  # earth or dung floor
            grp["s5m1q07"].isin([2, 3])     # raw bricks/mud or wood/bamboo walls
        ].sum()
        d[f"{prefix}pct_katcha_house"] = round(katcha / wtot * 100, 1)

        _suppress_low_n(d, prefix, n_obs)
        if d.get(f"{prefix}low_n"):
            n_suppressed += 1

        if dk in _MERGED_DISTRICTS:
            accumulate(out, dk, d)
        else:
            out[dk] = d

    print(f"  HIES Housing Quality: {len(out)} districts, {n_suppressed} suppressed (n<{MIN_SAMPLE_SIZE})")
    return out


# ── HIES Waste Management ────────────────────────────────────────────────────

def load_hies_waste(hies_dir, census_pop=None):
    """Aggregate HIES 2024-25 sec_05m3 waste management to district-level.

    HH-level (30K rows). Variables:
      s5m3q01: disposal method (1=open space, 2=municipal van, 3=private van,
               4=public bin, 5=road/street, 6=lake/river, 7=other)
      s5m3q02: time to nearest bin (1=not available, 2=1-5 min, 3=6-10 min, etc.)

    Returns: { norm_district: { hies_waste_*: value, … } }
    """
    import pandas as pd

    prefix = "hies_waste_"
    xwalk = _build_hies_crosswalk(hies_dir)

    w = pd.read_stata(str(hies_dir / "weight.dta"), convert_categoricals=False)
    w["dist_code"] = w["prcode"].astype(str).str[:4].astype(int)

    cols = ["prcode", "hhno", "s5m3q01", "s5m3q02"]
    waste = pd.read_stata(str(hies_dir / "sec_05m3_wastemanagment.dta"), convert_categoricals=False,
                          columns=cols)
    waste["dist_code"] = waste["prcode"].astype(str).str[:4].astype(int)
    waste["dk"] = waste["dist_code"].map(xwalk)
    waste = waste.merge(w[["prcode", "weight"]], on="prcode", how="left")

    # Post-stratification
    hies_cal = {}
    if census_pop:
        roster = pd.read_stata(str(hies_dir / "plist_roster.dta"), convert_categoricals=False,
                               columns=["prcode", "weight"])
        roster["dist_code"] = roster["prcode"].astype(str).str[:4].astype(int)
        roster["dk"] = roster["dist_code"].map(xwalk)
        for dk_val in roster["dk"].dropna().unique():
            if not dk_val or dk_val not in census_pop:
                continue
            w_pop = roster[roster["dk"] == dk_val]["weight"].sum()
            if w_pop > 0:
                hies_cal[dk_val] = census_pop[dk_val]["pop_total"] / w_pop

    out = {}
    n_suppressed = 0

    for dk, grp in waste.groupby("dk"):
        if not dk:
            continue
        n_obs = len(grp)
        cal = hies_cal.get(dk, 1.0)
        wt = grp["weight"].fillna(1) * cal
        wtot = wt.sum()
        if wtot <= 0:
            continue

        d = {}
        # Open dumping: s5m3q01 in (1=open space, 5=road/street, 6=lake/river)
        open_dump = wt[grp["s5m3q01"].isin([1, 5, 6])].sum()
        d[f"{prefix}pct_open_dumping"] = round(open_dump / wtot * 100, 1)

        # Municipal collection: s5m3q01 == 2 (municipal van from doorstep)
        municipal = wt[grp["s5m3q01"] == 2].sum()
        d[f"{prefix}pct_municipal_collection"] = round(municipal / wtot * 100, 1)

        # Any formal collection: municipal van (2), private van (3), public bin (4)
        formal = wt[grp["s5m3q01"].isin([2, 3, 4])].sum()
        d[f"{prefix}pct_formal_collection"] = round(formal / wtot * 100, 1)

        # Bin not accessible: s5m3q02 == 1
        no_bin = wt[grp["s5m3q02"] == 1].sum()
        d[f"{prefix}pct_no_bin_access"] = round(no_bin / wtot * 100, 1)

        _suppress_low_n(d, prefix, n_obs)
        if d.get(f"{prefix}low_n"):
            n_suppressed += 1

        if dk in _MERGED_DISTRICTS:
            accumulate(out, dk, d)
        else:
            out[dk] = d

    print(f"  HIES Waste: {len(out)} districts, {n_suppressed} suppressed (n<{MIN_SAMPLE_SIZE})")
    return out


# ── HIES Women's Decision-Making ─────────────────────────────────────────────

def load_hies_decisions(hies_dir, census_pop=None):
    """Aggregate HIES 2024-25 sec_04e women's decision-making to district-level.

    Individual-level (44K women). Key questions:
      s4eq01: who decides about women's education (1=father alone … 4=woman herself)
      s4eq02: who decides about women's work
      s4eq04: who decides about women's healthcare
      s4eq05: who decides family planning (contraception)
      s4eq06: who decides number of children
      s4eq03: reason women don't work

    Returns: { norm_district: { hies_wdm_*: value, … } }
    """
    import pandas as pd

    prefix = "hies_wdm_"
    xwalk = _build_hies_crosswalk(hies_dir)

    w = pd.read_stata(str(hies_dir / "weight.dta"), convert_categoricals=False)
    w["dist_code"] = w["prcode"].astype(str).str[:4].astype(int)

    cols = ["prcode", "hhno", "idc", "s4eq01", "s4eq02", "s4eq03", "s4eq04", "s4eq05", "s4eq06"]
    dm = pd.read_stata(str(hies_dir / "Sec_04e_decisionmaking.dta"), convert_categoricals=False,
                       columns=cols)
    dm["dist_code"] = dm["prcode"].astype(str).str[:4].astype(int)
    dm["dk"] = dm["dist_code"].map(xwalk)
    dm = dm.merge(w[["prcode", "weight"]], on="prcode", how="left")

    # Post-stratification
    hies_cal = {}
    if census_pop:
        roster = pd.read_stata(str(hies_dir / "plist_roster.dta"), convert_categoricals=False,
                               columns=["prcode", "weight"])
        roster["dist_code"] = roster["prcode"].astype(str).str[:4].astype(int)
        roster["dk"] = roster["dist_code"].map(xwalk)
        for dk_val in roster["dk"].dropna().unique():
            if not dk_val or dk_val not in census_pop:
                continue
            w_pop = roster[roster["dk"] == dk_val]["weight"].sum()
            if w_pop > 0:
                hies_cal[dk_val] = census_pop[dk_val]["pop_total"] / w_pop

    out = {}
    n_suppressed = 0

    for dk, grp in dm.groupby("dk"):
        if not dk:
            continue
        n_obs = len(grp)
        cal = hies_cal.get(dk, 1.0)
        wt = grp["weight"].fillna(1) * cal
        wtot = wt.sum()
        if wtot <= 0:
            continue

        d = {}
        # s4eq01: 1=woman herself, 2=father alone, 3=father+spouse,
        #         4=father consults woman, 5=father+spouse+woman, 6=male members, 7=other, 8=too old, 9=no interest
        edu_self = wt[grp["s4eq01"] == 1].sum()
        d[f"{prefix}pct_edu_self"] = round(edu_self / wtot * 100, 1)

        # Woman consulted: self(1) + father consults woman(4) + father+spouse+woman(5)
        edu_consulted = wt[grp["s4eq01"].isin([1, 4, 5])].sum()
        d[f"{prefix}pct_edu_consulted"] = round(edu_consulted / wtot * 100, 1)

        # Work decisions: s4eq02 same codes → woman herself = 1
        work_self = wt[grp["s4eq02"] == 1].sum()
        d[f"{prefix}pct_work_self"] = round(work_self / wtot * 100, 1)

        # Healthcare: s4eq04: 1=woman herself, 4=father consults woman, 5=father+spouse+woman
        health_consulted = wt[grp["s4eq04"].isin([1, 4, 5])].sum()
        d[f"{prefix}pct_health_consulted"] = round(health_consulted / wtot * 100, 1)

        # Family planning: s4eq05: 1=husband alone, 2=woman, 3=joint
        fp_joint = wt[grp["s4eq05"].isin([2, 3])].sum()
        d[f"{prefix}pct_fp_joint_or_self"] = round(fp_joint / wtot * 100, 1)

        fp_husband = wt[grp["s4eq05"] == 1].sum()
        d[f"{prefix}pct_fp_husband_alone"] = round(fp_husband / wtot * 100, 1)

        # Reason not working: s4eq03: 1=not permitted, 5=domestic burden
        not_permitted = wt[grp["s4eq03"] == 1].sum()
        d[f"{prefix}pct_not_permitted_work"] = round(not_permitted / wtot * 100, 1)

        domestic = wt[grp["s4eq03"] == 5].sum()
        d[f"{prefix}pct_domestic_burden"] = round(domestic / wtot * 100, 1)

        _suppress_low_n(d, prefix, n_obs)
        if d.get(f"{prefix}low_n"):
            n_suppressed += 1

        if dk in _MERGED_DISTRICTS:
            accumulate(out, dk, d)
        else:
            out[dk] = d

    print(f"  HIES Women's Decision-Making: {len(out)} districts, {n_suppressed} suppressed (n<{MIN_SAMPLE_SIZE})")
    return out


# ── PSLM Health Access ───────────────────────────────────────────────────────

def load_pslm_health(pslm_dir, census_pop=None):
    """Aggregate PSLM 2019-20 secd health access to district-level.

    Individual-level (870K rows). Variables:
      sdaq01: ill/injured in last 2 weeks (1=yes, 2=no)
      sdaq02: consulted anyone (1=yes, 2=no)
      sdaq03: where consulted (1=private, 2=govt hospital, 3=BHU/RHC, etc.)

    Post-stratifies to census population and applies n<30 suppression.
    Returns: { norm_district: { pslm_health_*: value, … } }
    """
    import pandas as pd

    prefix = "pslm_health_"
    out = {}

    # Load weights
    weight_path = pslm_dir / "weight_file.dta"
    wdf = pd.read_stata(str(weight_path), convert_categoricals=False)
    wdf["psu"] = wdf["psu"].astype(int)
    weights = wdf.set_index("psu")["weights"].to_dict()

    # District crosswalk
    with pd.io.stata.StataReader(str(pslm_dir / "roster.dta")) as reader:
        dist_labels = reader.value_labels().get("district", {})
    dist_code_to_key = {}
    for code, label in dist_labels.items():
        label_lower = label.strip().lower()
        if label_lower in PSLM_DISTRICT_CROSSWALK:
            dist_code_to_key[code] = PSLM_DISTRICT_CROSSWALK[label_lower]
        else:
            dist_code_to_key[code] = apply_crosswalk(norm(label_lower))

    # Post-stratification calibration
    pslm_cal = {}
    if census_pop:
        roster = pd.read_stata(str(pslm_dir / "roster.dta"), convert_categoricals=False,
                               columns=["hhcode", "psu", "district"])
        roster["psu_int"] = roster["psu"].astype(int)
        roster["w"] = roster["psu_int"].map(weights)
        roster["dk"] = roster["district"].map(dist_code_to_key)
        for dk_val in roster["dk"].dropna().unique():
            if not dk_val or dk_val not in census_pop:
                continue
            w_pop = roster[roster["dk"] == dk_val]["w"].sum()
            if w_pop > 0:
                pslm_cal[dk_val] = census_pop[dk_val]["pop_total"] / w_pop
        print(f"  PSLM Health post-stratification: {len(pslm_cal)} districts")

    # Load health data
    print("  Loading PSLM health (secd)...")
    health = pd.read_stata(str(pslm_dir / "secd.dta"), convert_categoricals=False,
                           columns=["hhcode", "psu", "district", "idc", "sdaq01", "sdaq02", "sdaq03"])
    health["psu_int"] = health["psu"].astype(int)
    health["w"] = health["psu_int"].map(weights)
    health["dk"] = health["district"].map(dist_code_to_key)

    n_suppressed = 0
    for dk, grp in health.groupby("dk"):
        if not dk:
            continue
        n_obs = len(grp)
        cal = pslm_cal.get(dk, 1.0)
        wt = grp["w"].fillna(1) * cal
        wtot = wt.sum()
        if wtot <= 0:
            continue

        d = {}
        # Morbidity rate: % ill in last 2 weeks
        ill = wt[grp["sdaq01"] == 1].sum()
        d[f"{prefix}morbidity_rate"] = round(ill / wtot * 100, 2)

        # Treatment seeking: among those ill, % who consulted
        ill_mask = grp["sdaq01"] == 1
        w_ill = wt[ill_mask].sum()
        if w_ill > 0:
            consulted = wt[ill_mask & (grp["sdaq02"] == 1)].sum()
            d[f"{prefix}pct_sought_treatment"] = round(consulted / w_ill * 100, 2)

            # Among those who consulted, % using govt facilities (2=govt hospital, 3=BHU/RHC)
            consulted_mask = ill_mask & (grp["sdaq02"] == 1)
            w_consulted = wt[consulted_mask].sum()
            if w_consulted > 0:
                govt = wt[consulted_mask & grp["sdaq03"].isin([2, 3])].sum()
                private = wt[consulted_mask & (grp["sdaq03"] == 1)].sum()
                d[f"{prefix}pct_govt_facility"] = round(govt / w_consulted * 100, 2)
                d[f"{prefix}pct_private_facility"] = round(private / w_consulted * 100, 2)

        _suppress_low_n(d, prefix, n_obs)
        if d.get(f"{prefix}low_n"):
            n_suppressed += 1
        out[dk] = d

    print(f"  PSLM Health: {len(out)} districts, {n_suppressed} suppressed (n<{MIN_SAMPLE_SIZE})")
    return out


# ── PSLM Digital Literacy ────────────────────────────────────────────────────

def load_pslm_digital(pslm_dir, census_pop=None):
    """Aggregate PSLM 2019-20 secc2 digital literacy to district-level.

    Individual-level (870K rows). Variables:
      sc2q01: computer access (5=no, 1=desktop, 2=laptop, 3=tablet, 4=other)
      sc2q05: mobile phone ownership (1=mobile, 2=smartphone, 3=none)
      sc2q08: internet use (1=yes, 2=no)

    Post-stratifies to census population and applies n<30 suppression.
    Returns: { norm_district: { pslm_digital_*: value, … } }
    """
    import pandas as pd

    prefix = "pslm_digital_"
    out = {}

    # Load weights
    weight_path = pslm_dir / "weight_file.dta"
    wdf = pd.read_stata(str(weight_path), convert_categoricals=False)
    wdf["psu"] = wdf["psu"].astype(int)
    weights = wdf.set_index("psu")["weights"].to_dict()

    # District crosswalk
    with pd.io.stata.StataReader(str(pslm_dir / "roster.dta")) as reader:
        dist_labels = reader.value_labels().get("district", {})
    dist_code_to_key = {}
    for code, label in dist_labels.items():
        label_lower = label.strip().lower()
        if label_lower in PSLM_DISTRICT_CROSSWALK:
            dist_code_to_key[code] = PSLM_DISTRICT_CROSSWALK[label_lower]
        else:
            dist_code_to_key[code] = apply_crosswalk(norm(label_lower))

    # Post-stratification calibration
    pslm_cal = {}
    if census_pop:
        r = pd.read_stata(str(pslm_dir / "roster.dta"), convert_categoricals=False,
                          columns=["hhcode", "psu", "district"])
        r["psu_int"] = r["psu"].astype(int)
        r["w"] = r["psu_int"].map(weights)
        r["dk"] = r["district"].map(dist_code_to_key)
        for dk_val in r["dk"].dropna().unique():
            if not dk_val or dk_val not in census_pop:
                continue
            w_pop = r[r["dk"] == dk_val]["w"].sum()
            if w_pop > 0:
                pslm_cal[dk_val] = census_pop[dk_val]["pop_total"] / w_pop
        print(f"  PSLM Digital post-stratification: {len(pslm_cal)} districts")

    # Load digital data (district column is NaN in secc2, get it from roster)
    print("  Loading PSLM digital literacy (secc2)...")
    digi = pd.read_stata(str(pslm_dir / "secc2.dta"), convert_categoricals=False,
                         columns=["hhcode", "psu", "idc", "sc2q01", "sc2q05", "sc2q06", "sc2q08"])
    digi["psu_int"] = digi["psu"].astype(int)
    digi["w"] = digi["psu_int"].map(weights)

    # Get district, age, sex from roster
    roster = pd.read_stata(str(pslm_dir / "roster.dta"), convert_categoricals=False,
                           columns=["hhcode", "idc", "district", "age", "sb1q4"])
    digi = digi.merge(roster[["hhcode", "idc", "district", "age", "sb1q4"]], on=["hhcode", "idc"], how="left")
    digi["dk"] = digi["district"].map(dist_code_to_key)

    n_suppressed = 0
    for dk, grp in digi.groupby("dk"):
        if not dk:
            continue
        # Focus on 10+ population for digital literacy
        g10 = grp[grp["age"] >= 10]
        n_obs = len(g10)
        cal = pslm_cal.get(dk, 1.0)
        wt = g10["w"].fillna(1) * cal
        wtot = wt.sum()
        if wtot <= 0:
            continue

        d = {}
        # Computer access: sc2q01 in (1=desktop, 2=laptop, 3=tablet, 4=other) — not 5=no
        has_computer = wt[g10["sc2q01"].isin([1, 2, 3, 4])].sum()
        d[f"{prefix}pct_computer_access"] = round(has_computer / wtot * 100, 2)

        # Smartphone ownership: sc2q05: 1=mobile, 2=smartphone, 3=none
        smartphone = wt[g10["sc2q05"] == 2].sum()
        d[f"{prefix}pct_smartphone"] = round(smartphone / wtot * 100, 2)

        # Any mobile: sc2q05 in (1=mobile, 2=smartphone)
        any_mobile = wt[g10["sc2q05"].isin([1, 2])].sum()
        d[f"{prefix}pct_any_mobile"] = round(any_mobile / wtot * 100, 2)

        # Internet use: sc2q08 == 1
        internet = wt[g10["sc2q08"] == 1].sum()
        d[f"{prefix}pct_internet_user"] = round(internet / wtot * 100, 2)

        # Gender gap: male vs female internet
        g10m = g10[g10["sb1q4"] == 1]
        g10f = g10[g10["sb1q4"] == 2]
        w10m = wt[g10["sb1q4"] == 1].sum()
        w10f = wt[g10["sb1q4"] == 2].sum()
        if w10m > 0:
            d[f"{prefix}pct_internet_male"] = round(
                wt[(g10["sc2q08"] == 1) & (g10["sb1q4"] == 1)].sum() / w10m * 100, 2)
        if w10f > 0:
            d[f"{prefix}pct_internet_female"] = round(
                wt[(g10["sc2q08"] == 1) & (g10["sb1q4"] == 2)].sum() / w10f * 100, 2)

        _suppress_low_n(d, prefix, n_obs)
        if d.get(f"{prefix}low_n"):
            n_suppressed += 1
        out[dk] = d

    print(f"  PSLM Digital: {len(out)} districts, {n_suppressed} suppressed (n<{MIN_SAMPLE_SIZE})")
    return out


# ── Main builder ─────────────────────────────────────────────────────────────

_KARACHI_DISTRICTS = ["karachi central", "karachi east", "karachi south",
                      "karachi west", "keamari", "korangi", "malir"]


def _spread_presplit_karachi(table, label=""):
    """Carry a source's single "Karachi" record across all seven districts.

    Karachi became seven districts partway through the period this site covers.
    Sources whose geography predates the split — the PDHS 2017-18 sampling
    frame, for instance — carry one Karachi category, and matching them against
    the seven-district boundary file drops them entirely. That silently removed
    all health indicators for roughly 20 million people, and is the same class
    of failure as the HIES "karachi" key described on merge_into().

    The rule adopted here: where the split would cost us the data, fall back to
    Karachi as a whole and label it, rather than either discarding a real
    sample or implying a district estimate the source never made. Each of the
    seven districts shows the city-wide value with `<prefix>_coverage:
    "karachi_citywide"`, so the geography actually measured travels with the
    number. This mirrors how division-level HIES urban strata are handled.

    Only rates and means are involved, so nothing is apportioned. Sample sizes
    travel unchanged and are therefore the city's, not the district's — which
    is why the coverage flag matters when reading them.
    """
    if "karachi" not in table:
        return table
    out = dict(table)
    citywide = out.pop("karachi")
    # Flag under the same prefix as the fields themselves (dhs_, hies_, …).
    prefixes = {k.split("_", 1)[0] for k in citywide if "_" in k}
    for dk in _KARACHI_DISTRICTS:
        rec = dict(citywide)
        for p in prefixes:
            rec[f"{p}_coverage"] = "karachi_citywide"
        out.setdefault(dk, {}).update(rec)
    print(f"  {label or 'table'}: Karachi predates the district split — "
          f"city-wide record carried across {len(_KARACHI_DISTRICTS)} districts "
          f"(flagged karachi_citywide)")
    return out


# Districts created after the survey sampling frames were drawn, mapped to the
# district they were carved out of. Applied only where the successor has no
# data of its own for a given source; see _inherit_from_parent_district().
_SUCCESSOR_DISTRICTS = {
    # Keamari was carved out of Karachi West in 2020. It appears in Census
    # 2023 (2.07m people) but in none of the survey frames — PSLM 2019-20,
    # LFS 2020-21, LFS 2024-25 and HIES 2024-25 all predate it or still treat
    # it as part of Karachi West. It is the only district on the site with a
    # census population and no survey data whatsoever.
    "keamari": "karachi west",
}


def _inherit_from_parent_district(data):
    """Fill a successor district's empty survey fields from its parent.

    Where a district was split off after a survey was fielded, the survey has
    no record of it — not because it was missed, but because it did not exist.
    Leaving it blank implies the data is absent when in fact the household was
    surveyed, just counted under the parent's name.

    Only families the successor has *nothing* for are filled, existing values
    are never overwritten, and each inherited family carries
    `<prefix>_inherited_from` naming the parent, so the substitution is visible
    rather than implied. Census fields are untouched: the census does count
    these districts separately and its figures are genuinely their own.

    Note that sample sizes travel unchanged and describe the parent, which is
    what the flag is there to signal.
    """
    # mics_ is included so Keamari inherits Karachi West's MICS figures. Every
    # MICS round here predates the 2020 split, so Keamari's households were
    # surveyed — just counted under Karachi West.
    families = ("hies_", "pslm_", "lfs21_", "lfs25_", "ec_", "dhs_", "mics_")
    for child, parent in _SUCCESSOR_DISTRICTS.items():
        if child not in data or parent not in data:
            continue
        filled = []
        for fam in families:
            child_has = any(k.startswith(fam) and v is not None
                            for k, v in data[child].items())
            if child_has:
                continue
            inherited = {k: v for k, v in data[parent].items()
                         if k.startswith(fam) and v is not None}
            if not inherited:
                continue
            data[child].update(inherited)
            data[child][f"{fam}inherited_from"] = parent
            filled.append(f"{fam.rstrip('_')} ({len(inherited)})")
        if filled:
            print(f"  {child}: created after the survey frames were drawn — "
                  f"inherited from {parent}: {', '.join(filled)}")
    return data


# Districts split off after Census 2017, mapped to the district they came from.
# Their 2017 and 2023 boundaries are not comparable, so a naive 2023-2017 diff
# reads the boundary change as real change. See _fix_boundary_change_pairs().
_BOUNDARY_PAIRS = {"keamari": "karachi west"}

_RATE_RE = re.compile(
    r"(ratio|rate|pct|percent|proportion|avg_|average|density|_per_|_size)")


def _is_rate_field(key):
    """True for fields that must not be summed when combining two districts."""
    return bool(_RATE_RE.search(key))


def _fix_boundary_change_pairs(data):
    """Make the 2017-2023 comparison honest where a district was split.

    Keamari was carved out of Karachi West in 2020. Census 2017 therefore has
    no Keamari row, and Karachi West's 2017 population (3,907,065) covers the
    area that is now both districts. Differenced naively against Karachi West's
    2023 population alone (2,679,380) that reads as a loss of 1.23 million
    people and 559 km2 — the largest population decline anywhere on the site,
    and entirely an artefact of the boundary moving. The combined area actually
    grew by 840,766, or 21.5 per cent.

    Census 2023 does measure the two separately and correctly, so those figures
    are left alone. Only the 2017 fields and the derived diffs are treated as
    belonging to the combined unit:

      * the child inherits the parent's 2017 row, which already describes the
        combined pre-split area;
      * both districts' diffs are recomputed against the combined 2023 total,
        summing counts and recomputing rates from those sums;
      * both carry `<family>_boundary_change` naming the counterpart, so the
        shared figure is visible rather than implied.

    A reader must not sum the 2017 column across the pair — it is one figure
    shown twice, which is what the flag is there to signal.
    """
    for child, parent in _BOUNDARY_PAIRS.items():
        if child not in data or parent not in data:
            continue
        c, p = data[child], data[parent]

        # 1. The child's 2017 row is the parent's: one pre-split area.
        for k, v in list(p.items()):
            if "_2017_" in k and c.get(k) is None:
                c[k] = v

        # 2. Combine 2023, then diff both against the shared 2017 baseline.
        families = {k.split("_2017_")[0] for k in p if "_2017_" in k}
        for fam in families:
            k17 = [k for k in p if k.startswith(f"{fam}_2017_")]
            for k in k17:
                suffix = k.split("_2017_", 1)[1]
                k23 = f"{fam}_2023_{suffix}"
                a, b = c.get(k23), p.get(k23)
                if a is None or b is None or p.get(k) is None:
                    continue
                if _is_rate_field(suffix):
                    # Weight by 2023 population; fall back to a plain mean.
                    wa = c.get("t1_2023_pop_total") or 0
                    wb = p.get("t1_2023_pop_total") or 0
                    combined = ((a * wa + b * wb) / (wa + wb)
                                if (wa + wb) else (a + b) / 2)
                else:
                    combined = a + b
                diff = round(combined - p[k], 4)
                c[f"{fam}_diff_{suffix}"] = diff
                p[f"{fam}_diff_{suffix}"] = diff
            if k17:
                c[f"{fam}_boundary_change"] = parent
                p[f"{fam}_boundary_change"] = child

        print(f"  {child}/{parent}: split since Census 2017 — 2017 row shared "
              f"and change recomputed on the combined area")
    return data


def merge_into(target, source, valid_keys=None, label=None):
    """Merge source dict-of-dicts into target dict-of-dicts.

    If `valid_keys` is supplied (the GeoJSON district keys), any source key
    that is not a real district is reported rather than silently written.

    This guard exists because of a real failure. The hand-written HIES table
    mapped all six of Karachi division's slots to a single key "karachi".  When
    Karachi was split into seven separate polygons on 9 August 2026, "karachi"
    stopped being a district key — and every HIES figure for Karachi was
    written to a key nothing reads.  Nothing errored, no count changed
    visibly, and the data simply vanished from the site.  Lahore kept its
    (wrongly attributed) figures because "lahore" was still a valid key, which
    is why the gap looked arbitrary rather than systematic.
    """
    orphans = []
    for key, vals in source.items():
        if valid_keys is not None and key not in valid_keys:
            orphans.append(key)
            continue
        if key not in target:
            target[key] = {}
        target[key].update(vals)
    if orphans:
        print(f"  WARNING: {label or 'table'} wrote {len(orphans)} row(s) to keys "
              f"that are not districts, so the data was dropped: "
              f"{', '.join(sorted(orphans)[:8])}"
              f"{' …' if len(orphans) > 8 else ''}")
    return orphans

def compute_diffs(data):
    """For each pair of 2017/2023 indicators with the same suffix, add a _diff field."""
    for district, vals in data.items():
        keys_2017 = [k for k in vals if "_2017_" in k]
        for k17 in keys_2017:
            suffix = k17.split("_2017_", 1)[1]
            # Find matching 2023 key
            k23 = k17.replace("_2017_", "_2023_")
            if k23 in vals and vals[k17] is not None and vals[k23] is not None:
                diff_key = k17.split("_2017_")[0] + "_diff_" + suffix
                vals[diff_key] = round(vals[k23] - vals[k17], 4)

def main():
    geo_index = load_geojson_names()
    data = {}  # norm_name -> { indicators }

    # ── Load all tables ──────────────────────────────────────────────────
    tables = []

    # Table 1
    t1_2017 = PBS / "Census 2017" / "final tables" / "table1_combined_2017.csv"
    t1_2023 = PBS / "Census 2023" / "final tables" / "table1_combined_2023.csv"
    if t1_2017.exists():
        tables.append(("Table 1 (2017)", load_table1(t1_2017, "2017")))
    if t1_2023.exists():
        tables.append(("Table 1 (2023)", load_table1(t1_2023, "2023")))

    # Table 5
    t5_2017 = PBS / "Census 2017" / "final tables" / "table05_combined_2017.csv"
    t5_2023 = PBS / "Census 2023" / "final tables" / "table05_combined_2023.csv"
    if t5_2017.exists():
        tables.append(("Table 5 (2017)", load_table5(t5_2017, "2017")))
    if t5_2023.exists():
        tables.append(("Table 5 (2023)", load_table5(t5_2023, "2023")))

    # Table 12 (literacy)
    t12_2017 = PBS / "Census 2017" / "final tables" / "table12_combined_2017.csv"
    t12_2023 = PBS / "Census 2023" / "final tables" / "table12_combined_2023.csv"
    if t12_2017.exists():
        tables.append(("Table 12 (2017)", load_table12_2017(t12_2017)))
    if t12_2023.exists():
        tables.append(("Table 12 (2023)", load_table12_2023(t12_2023)))

    # Education (2017): Use Table 15 (total pop 5+, includes never-attended)
    # instead of Table 14 (literate-only), so 2017 is comparable to 2023 Table 13.
    # We map Table 15 output to t_edu_2017_* keys for unified Education group.
    t15_2017 = PBS / "Census 2017" / "final tables" / "table15_combined_2017.csv"
    if t15_2017.exists():
        t15_data = load_table15_2017(t15_2017)
        # Remap t15_2017_* keys → t_edu_2017_* keys
        remapped = {}
        for dist, vals in t15_data.items():
            remapped[dist] = {k.replace("t15_2017_", "t_edu_2017_"): v for k, v in vals.items()}
        tables.append(("Education 2017 (Table 15 → t_edu)", remapped))

    # Employment: table16 (2017)
    t16_2017 = PBS / "Census 2017" / "final tables" / "table16_combined_2017csv.csv"
    if t16_2017.exists():
        tables.append(("Employment (2017)", load_employment_table_clean(t16_2017, "2017")))

    # Table 16 PDFs: gender-disaggregated employment (2017)
    t16_pdf_dir = PBS / "Census 2017" / "pbs_2017_table16"
    if t16_pdf_dir.exists() and any(t16_pdf_dir.glob("*.pdf")):
        try:
            tables.append(("Employment 2017 Gender (PDFs)", load_table16_2017_pdfs(t16_pdf_dir)))
        except Exception as e:
            print(f"  WARNING: Table 16 PDF parsing failed: {e}")

    # Census 2023 Education (Table 13) — try raw per-province first (includes Sindh/Karachi),
    # fall back to combined CSV
    t13_raw_dir = PBS / "Census 2023" / "census2023_all_tables" / "table_13"
    t13_2023 = PBS / "Census 2023" / "final tables" / "table13_combined_2023.csv"
    if t13_raw_dir.exists() and any(t13_raw_dir.glob("table_13_*.csv")):
        tables.append(("Education 2023 (raw per-province)", load_education_2023_raw(t13_raw_dir)))
    elif t13_2023.exists():
        tables.append(("Education 2023 (combined)", load_education_table_clean(t13_2023, "2023")))

    # Census 2023 Employment (Table 14) — prefer raw per-province (correct categories),
    # fall back to combined CSV
    t14_raw_dir = PBS / "Census 2023" / "census2023_all_tables" / "table_14"
    t14_2023 = PBS / "Census 2023" / "final tables" / "table14_combined_2023.csv"
    if t14_raw_dir.exists() and any(t14_raw_dir.glob("table_14_*.csv")):
        tables.append(("Employment 2023 (raw per-province)", load_employment_2023_raw(t14_raw_dir)))
    elif t14_2023.exists():
        tables.append(("Employment 2023 (combined)", load_employment_table_clean(t14_2023, "2023")))

    # PSLM 2019-20 microdata — loaded later with census_pop for post-stratification
    pslm_dir = PBS / "Microdata" / "PSLM 2019-20" / "stata data"

    # Economic Census
    ec_dir = PBS / "Economic Census"
    if ec_dir.exists():
        try:
            tables.append(("Economic Census", load_economic_census(ec_dir)))
        except Exception as e:
            print(f"  WARNING: Economic Census failed: {e}")

    # ── Build census population reference for post-stratification ──
    # Merge census tables loaded so far to extract 2023 pop by sex
    _census_data = {}
    for name, tbl in tables:
        merge_into(_census_data, tbl)
    census_pop = _load_census_pop(_census_data)
    print(f"  Census pop for post-stratification: {len(census_pop)} districts")

    # PSLM 2019-20 microdata (needs census_pop for post-stratification)
    if pslm_dir.exists():
        try:
            tables.append(("PSLM 2019-20", load_pslm(pslm_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: PSLM failed: {e}")

    # PSLM 2019-20 district FIES, as published by PBS. Whole-district, so this
    # is the food-insecurity series the site should lead with; the HIES 2024-25
    # equivalent is rural-only. Reads a CSV, no microdata dependency.
    try:
        tables.append(("PSLM FIES 2019-20", load_pslm_fies()))
    except Exception as e:
        print(f"  WARNING: PSLM FIES failed: {e}")

    # LFS 2020-21
    lfs_dir = PBS / "Microdata" / "LFS"
    if lfs_dir.exists():
        try:
            tables.append(("LFS 2020-21", load_lfs_2021(lfs_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: LFS 2020-21 failed: {e}")

    # LFS 2024-25
    if lfs_dir.exists():
        try:
            tables.append(("LFS 2024-25", load_lfs_2025(lfs_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: LFS 2024-25 failed: {e}")

    # HIES 2024-25
    hies_dir = PBS / "Microdata" / "HEIS"
    if hies_dir.exists():
        try:
            tables.append(("HIES 2024-25", load_hies(hies_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: HIES 2024-25 failed: {e}")

    # HIES ICT & Digital Access
    if hies_dir.exists():
        try:
            tables.append(("HIES ICT", load_hies_ict(hies_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: HIES ICT failed: {e}")

    # HIES Housing Quality (materials)
    if hies_dir.exists():
        try:
            tables.append(("HIES Housing Quality", load_hies_housing_quality(hies_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: HIES Housing Quality failed: {e}")

    # HIES Waste Management
    if hies_dir.exists():
        try:
            tables.append(("HIES Waste Management", load_hies_waste(hies_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: HIES Waste Management failed: {e}")

    # HIES Women's Decision-Making
    if hies_dir.exists():
        try:
            tables.append(("HIES Women's Decisions", load_hies_decisions(hies_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: HIES Women's Decisions failed: {e}")

    # PSLM Health Access
    if pslm_dir.exists():
        try:
            tables.append(("PSLM Health Access", load_pslm_health(pslm_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: PSLM Health failed: {e}")

    # PSLM Digital Literacy
    if pslm_dir.exists():
        try:
            tables.append(("PSLM Digital Literacy", load_pslm_digital(pslm_dir, census_pop=census_pop)))
        except Exception as e:
            print(f"  WARNING: PSLM Digital failed: {e}")

    # PDHS 2017-18 (NIPS microdata) — health & demographic indicators.
    # Standalone module; see etl/dhs_district.py for methodology + source.
    #
    # The PDHS microdata is not redistributable and is not in the repo, so on
    # most machines the directory below is absent. It used to be skipped
    # silently, which meant a full rebuild quietly dropped all 24 dhs_* fields
    # AND the 17 AJK/GB districts that only the PDHS reaches — the rebuild
    # would write 130 districts where the site serves 147, with no warning.
    # The computed output is committed as dhs_district_indicators.json, so fall
    # back to it and rebuild from microdata only when the microdata is present.
    dhs_dir = PBS / "Microdata" / "DHS 2017-18"
    dhs_cache = HERE / "dhs_district_indicators.json"
    if dhs_dir.exists():
        try:
            from dhs_district import compute as compute_dhs
            tables.append(("PDHS 2017-18", compute_dhs(dhs_dir)))
        except Exception as e:
            print(f"  WARNING: DHS 2017-18 failed: {e}")
    elif dhs_cache.exists():
        with open(dhs_cache, encoding="utf-8") as fh:
            dhs_cached = json.load(fh)
        print(f"  PDHS 2017-18: microdata not present, using cached "
              f"{dhs_cache.name} ({len(dhs_cached)} districts)")
        tables.append(("PDHS 2017-18 (cached)", dhs_cached))
    else:
        print("  WARNING: no PDHS microdata and no cached indicators — "
              "24 dhs_* fields and the AJK/GB districts will be absent")

    # MICS — district-designed survey rounds, one per province/region.
    # Standalone module; see etl/mics_district.py for methodology and sources.
    #
    # Same caching arrangement as the PDHS above, and for a sharper reason. The
    # inputs are built panels that live in the Adaad repo, not here, and one of
    # the three (AJK) is transcribed from a published report and cannot be
    # recomputed from anything at all. The committed JSON is therefore the
    # authoritative copy for this repo, and recomputation is the exception.
    mics_panels = Path(os.environ.get("MICS_PANEL_DIR", "")) if os.environ.get("MICS_PANEL_DIR") else None
    mics_cache = HERE / "mics_district_indicators.json"
    if mics_panels and mics_panels.exists():
        try:
            from mics_district import compute as compute_mics
            tables.append(("MICS 2016-2021", compute_mics(mics_panels)))
        except Exception as e:
            print(f"  WARNING: MICS failed: {e}")
    elif mics_cache.exists():
        with open(mics_cache, encoding="utf-8") as fh:
            mics_cached = json.load(fh)
        print(f"  MICS: using cached {mics_cache.name} "
              f"({len(mics_cached)} districts)")
        tables.append(("MICS 2016-2021 (cached)", mics_cached))
    else:
        print("  WARNING: no MICS panels and no cached indicators — "
              "18 mics_* fields will be absent")

    # ── Merge ────────────────────────────────────────────────────────────
    # Every source key is checked against the GeoJSON district list. A table
    # that writes to a non-district key loses that data silently otherwise;
    # see the note on merge_into().
    print(f"Loaded {len(tables)} table-year combinations:")
    valid_keys = set(geo_index)
    all_orphans = {}
    for name, tbl in tables:
        # Any source still keyed to pre-split Karachi is carried across the
        # seven districts rather than dropped on the boundary mismatch.
        tbl = _spread_presplit_karachi(tbl, label=name)
        orphans = merge_into(data, tbl, valid_keys=valid_keys, label=name)
        if orphans:
            all_orphans[name] = orphans
        print(f"  {name}: {len(tbl)} districts"
              f"{f' ({len(orphans)} dropped)' if orphans else ''}")
    if all_orphans:
        print("\n  ORPHANED KEYS — these rows were computed and then discarded:")
        for name, orphans in all_orphans.items():
            print(f"    {name}: {', '.join(sorted(orphans))}")

    # ── Compute education percentages from raw counts ──────────────────
    for key, vals in data.items():
        for year in ("2017", "2023"):
            compute_education_pcts(vals, year)

    # ── Recompute urban proportion from T5 for merged districts ─────────
    for key, vals in data.items():
        for year in ("2017", "2023"):
            total = vals.get(f"t5_{year}_total_all")
            urban = vals.get(f"t5_{year}_urban_all")
            rural = vals.get(f"t5_{year}_rural_all")
            if total and urban is not None and vals.get(f"t1_{year}_urban_proportion") is None:
                vals[f"t1_{year}_urban_proportion"] = round(urban / total * 100, 2)
            # Urban/rural proportions for the T5 urbanRural group
            if total and total > 0:
                if urban is not None:
                    vals[f"t5_{year}_pct_urban"] = round(urban / total * 100, 2)
                if rural is not None:
                    vals[f"t5_{year}_pct_rural"] = round(rural / total * 100, 2)

    # ── Districts created after the survey frames were drawn ─────────────
    _inherit_from_parent_district(data)

    # ── Compute diffs ────────────────────────────────────────────────────
    compute_diffs(data)

    # Districts split since Census 2017 need their diffs recomputed on the
    # combined area; must run after compute_diffs, which would otherwise leave
    # the boundary change showing as real change.
    _fix_boundary_change_pairs(data)

    # Work and unemployment were not counted alike in 2017 and 2023.
    from comparability import drop_changes
    drop_changes(data)

    # Preserve reviewed original-PDF corrections across legacy-source rebuilds.
    # Also recomputes dependent education rates and the shared Karachi change.
    from census_corrections import apply_verified_census_corrections
    apply_verified_census_corrections(data)

    # ── Add GeoJSON metadata & match report ──────────────────────────────
    matched, unmatched_csv, unmatched_geo = 0, [], []

    output = {}
    for key, vals in data.items():
        geo = geo_index.get(key)
        if geo:
            matched += 1
            vals["_display_name"] = geo["display"]
            vals["_province"] = geo["province"]
        else:
            unmatched_csv.append(key)
            # Try fuzzy: find closest geo key
            best, best_score = None, 0
            for gk, gv in geo_index.items():
                # simple overlap score
                common = len(set(key.split()) & set(gk.split()))
                if common > best_score:
                    best_score = common
                    best = (gk, gv)
            if best and best_score > 0:
                vals["_display_name"] = best[1]["display"]
                vals["_province"] = best[1]["province"]
                vals["_fuzzy_match"] = best[0]
            else:
                vals["_display_name"] = key.title()
                vals["_province"] = "Unknown"
        output[key] = vals

    # Districts in GeoJSON but not in any CSV
    for gk in geo_index:
        if gk not in data:
            unmatched_geo.append(gk)

    print(f"\n── Match report ──")
    print(f"  CSV districts:     {len(data)}")
    print(f"  GeoJSON districts: {len(geo_index)}")
    print(f"  Matched:           {matched}")
    print(f"  CSV-only:          {len(unmatched_csv)}")
    if unmatched_csv:
        for u in sorted(unmatched_csv):
            print(f"    {u}")
    print(f"  GeoJSON-only:      {len(unmatched_geo)}")
    if unmatched_geo:
        for u in sorted(unmatched_geo):
            print(f"    {u}")

    # ── Sanitise NaN / Infinity / numpy types (invalid in JSON) ────────────
    import math
    import numpy as np
    for vals in output.values():
        for k, v in list(vals.items()):
            if isinstance(v, (np.floating, np.integer)):
                v = v.item()  # convert numpy scalar to Python native
                vals[k] = v
            if isinstance(v, float):
                if math.isnan(v) or math.isinf(v):
                    vals[k] = None
                else:
                    # Clean up float32 precision artifacts (e.g. 86.800003 → 86.8)
                    vals[k] = round(v, 4)

    # ── Write output ─────────────────────────────────────────────────────
    os.makedirs(OUT.parent, exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)
    print(f"\nWrote {len(output)} districts -> {OUT}")

    # ── Also write the inlined copy the pages actually read ──────────────
    # map.html loads data/census_data.js and app.js *prefers* window.DD_DATA
    # over fetching districts.json, because the inlined form is what makes the
    # site work from file://. That means districts.json alone is not the live
    # data: until this build the two had drifted, and a corrected districts.json
    # sat on the site doing nothing while census_data.js served the old
    # numbers. Writing both here is the only way they stay in step.
    geo_path = HERE.parent / "app" / "data" / "pakistan_districts_province_boundries.geojson"
    if geo_path.exists():
        with open(geo_path, encoding="utf-8") as f:
            geo_blob = json.load(f)
        with open(INLINE_OUT, "w", encoding="utf-8") as f:
            f.write("/* Pakistan Data Atlas district data — inlined for file:// "
                    "(window.DD_GEO / window.DD_DATA).\n"
                    f"   Generated by etl/build_dataset.py — do not hand-edit. "
                    f"{len(output)} districts. */\n")
            f.write("window.DD_GEO=")
            json.dump(geo_blob, f, ensure_ascii=False, separators=(",", ":"))
            f.write(";\n")
            f.write("window.DD_DATA=")
            json.dump(output, f, ensure_ascii=False, separators=(",", ":"))
            f.write(";\n")
        print(f"Wrote inlined copy       -> {INLINE_OUT}")
    else:
        print(f"  WARNING: {geo_path.name} not found — census_data.js NOT "
              f"regenerated. The site reads that file, so it will keep serving "
              f"the previous data.")

if __name__ == "__main__":
    main()
