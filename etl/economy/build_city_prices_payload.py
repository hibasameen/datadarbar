#!/usr/bin/env python3
"""The payload behind Economy's city prices card: app/data/city_prices.js.

    python3 etl/economy/build_city_prices_payload.py

Reads city_prices_monthly from app/data/warehouse, so the card and the table can
never disagree. Takes the current basket only (2015-16 base, January 2020 on):
specifications and package sizes changed with the basket, so a line drawn across
December 2019 would show a change of bag size as a change of price. Values are
PBS's, unrounded and unfilled; a price PBS left blank is null.

The page loads this file only when the card is opened, because it is larger than
the other price series together. Needs duckdb.
"""
import json
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parents[2]
SRC = REPO / "app" / "data" / "warehouse" / "city_prices_monthly.parquet"
OUT = REPO / "app" / "data" / "city_prices.js"
BASKET = "2015-16"

# PBS's serial number -> (short name, what one price buys). PBS's own wording goes
# into the payload beside it and is shown under the chart.
GROUPS = [
    ("Flour, rice and bread", {1: ("Wheat flour", "20 kg bag"), 2: ("Basmati rice, broken", "kg"),
                               3: ("Irri rice", "kg"), 4: ("Bread, small", "loaf")}),
    ("Meat, milk and eggs", {5: ("Beef with bone", "kg"), 6: ("Mutton", "kg"), 7: ("Chicken, live", "kg"),
                             8: ("Fresh milk", "litre"), 9: ("Curd", "kg"), 10: ("Powdered milk", "390 g pack"),
                             11: ("Eggs", "dozen")}),
    ("Pulses", {17: ("Masoor", "kg"), 18: ("Moong", "kg"), 19: ("Mash", "kg"), 20: ("Gram", "kg")}),
    ("Vegetables and fruit", {21: ("Potatoes", "kg"), 22: ("Onions", "kg"), 23: ("Tomatoes", "kg"),
                              28: ("Garlic", "kg"), 16: ("Bananas", "dozen")}),
    ("Oil and ghee", {12: ("Mustard oil", "kg"), 13: ("Cooking oil", "5 litre tin"),
                      14: ("Vegetable ghee, tin", "2.5 kg tin"), 15: ("Vegetable ghee, pouch", "1 kg pouch")}),
    ("Sugar, salt, spice and tea", {24: ("Sugar", "kg"), 25: ("Gur", "kg"), 26: ("Salt", "800 g packet"),
                                    27: ("Chilli powder", "200 g packet"), 29: ("Tea", "190 g packet")}),
    ("Eating out", {30: ("Cooked beef at a hotel", "plate"), 31: ("Cooked daal at a hotel", "plate"),
                    32: ("Cup of tea", "cup")}),
    ("Fuel, power and phone", {47: ("Petrol", "litre"), 48: ("Diesel", "litre"), 49: ("LPG", "11.67 kg cylinder"),
                               43: ("Firewood", "40 kg"), 41: ("Electricity, up to 50 units", "unit"),
                               42: ("Gas, lowest slab", "MMBTU"), 50: ("Telephone call", "minute")}),
    ("Clothing and shoes", {34: ("Long cloth", "metre"), 35: ("Shirting", "metre"), 36: ("Printed lawn", "metre"),
                            37: ("Georgette", "metre"), 38: ("Men’s sandals", "pair"),
                            39: ("Men’s chappals", "pair"), 40: ("Women’s sandals", "pair")}),
    ("Household", {45: ("Washing soap", "250 g cake"), 51: ("Toilet soap", "115 g cake"), 46: ("Matches", "box"),
                   44: ("Energy saver bulb", "bulb"), 33: ("Cigarettes", "packet of 20")}),
]


def main():
    con = duckdb.connect()
    con.execute(f"CREATE VIEW p AS SELECT * FROM '{SRC.as_posix()}' WHERE basket = '{BASKET}'")
    months = [r[0] for r in con.sql("SELECT DISTINCT month FROM p ORDER BY 1").fetchall()]
    cities = con.sql("SELECT DISTINCT city, province FROM p ORDER BY 1").fetchall()
    y, m = map(int, months[0].split("-"))
    want = [f"{y + (m - 1 + i) // 12}-{(m - 1 + i) % 12 + 1:02d}" for i in range(len(months))]
    assert months == want, "a month is missing"
    at = {m: i for i, m in enumerate(months)}
    ci = {c: i for i, (c, _) in enumerate(cities)}

    # November 2023's gas row carries PBS's different wording as an item id of its own,
    # for one month; it is left out, so the gas line has a gap there.
    wanted = {f"{BASKET}-{n:02d}" for _, items in GROUPS for n in items}
    have = {r[0] for r in con.sql("SELECT DISTINCT item_id FROM p").fetchall()}
    assert wanted <= have and have - wanted == {f"{BASKET}-42-Q1"}, sorted(have ^ wanted)

    items, shown = [], 0
    for group, members in GROUPS:
        for n, (name, per) in members.items():
            iid = f"{BASKET}-{n:02d}"
            nat = [None] * len(months)
            v = [[None] * len(months) for _ in cities]
            rows = con.execute("SELECT month, city, price_pkr, national_average_price_pkr, description, unit "
                               "FROM p WHERE item_id = ?", [iid]).fetchall()
            for month, city, price, avg, desc, unit in rows:
                v[ci[city]][at[month]] = price
                nat[at[month]] = avg
                shown += price is not None
            items.append({"id": f"{n:02d}", "g": group, "n": name, "per": per, "pbs": desc,
                          "unit": unit, "nat": nat, "v": v})
    published = con.sql("SELECT count(price_pkr) FROM p WHERE item_id NOT LIKE '%Q1'").fetchone()[0]
    assert shown == published, f"{shown} prices in the payload, {published} in the table"

    doc = {"months": months, "cities": [c for c, _ in cities], "items": items}
    OUT.write_text("/* Pakistan Data Atlas - city prices of essential items. Generated by\n"
                   "   etl/economy/build_city_prices_payload.py; do not edit by hand. */\n"
                   "window.DD_CITY_PRICES=" + json.dumps(doc, ensure_ascii=False, separators=(",", ":")) + ";\n",
                   encoding="utf-8")
    print(f"  {len(items)} items, {len(cities)} cities, {months[0]} to {months[-1]}, {shown:,} prices "
          f"-> {OUT.relative_to(REPO)} ({OUT.stat().st_size / 1e3:.0f} KB)")


if __name__ == "__main__":
    main()
