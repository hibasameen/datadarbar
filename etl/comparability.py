"""Census figures that must not be compared between 2017 and 2023.

Both censuses print people employed and people out of work, and both tables are read
correctly, but the two do not measure the same thing. Between them the share of people
aged ten and over in the labour force goes from 32 to 49 per cent and unemployment from
9 to 22 per cent, while the Labour Force Survey has unemployment at 6.3 per cent in
2020-21 and 6.9 in 2024-25. In Panjgur the count of employed people rises eightfold, more
than half of them unpaid family helpers, so the unemployment rate "falls" by 13 points
while the number unemployed rises almost fivefold.

Each year is shown. The change is not stored, offered on the map or set side by side.
"""

NO_CHANGE = {"employment": ("worked", "seeking_work",
                            "lfpr", "lfpr_male", "lfpr_female",
                            "employment_ratio", "employment_ratio_male", "employment_ratio_female",
                            "unemployment_rate", "unemployment_rate_male", "unemployment_rate_female")}
FIELD_PREFIX = {"employment": "t_emp"}

NOTE = ("The 2017 and 2023 censuses did not count work and unemployment the same way, so the two years "
        "cannot be compared. The Labour Force Survey is the better guide to unemployment: 6.9% nationally "
        "in 2024-25, against 22% in the 2023 census.")


def drop_changes(data):
    """Remove the stored 2017 to 2023 change for these figures from districts.json's records."""
    n = 0
    for rec in data.values():
        for group, names in NO_CHANGE.items():
            for name in names:
                n += rec.pop(f"{FIELD_PREFIX[group]}_diff_{name}", None) is not None
    return n
