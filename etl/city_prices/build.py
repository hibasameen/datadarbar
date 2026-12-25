#!/usr/bin/env python3
"""City prices of essential items, monthly, from PBS's price annexures.

    python3 etl/city_prices/build.py [--raw DIR] [--out DIR]

PBS prints, each month, the average retail price of the items in its Sensitive Price
Indicator basket in 17 cities, with the national average and its change on the month and
on the year. The extract in raw_data/pbs_spi_full_series_2019_2026/ (10 November 2026)
holds every month from January 2019 to October 2026 in one CSV; its README records how it
was assembled and what to watch for. This writes that extract to the warehouse unchanged:

  city_prices_monthly   one row per month, item and city (prices in rupees)
  city_price_items      one row per item: what it is, its unit, basket and months covered

Nothing is filled in. A price PBS left blank stays blank with price_status saying so.
The only column added is province, from the city.

Two baskets: 53 items on the 2007-08 base through December 2019, 51 on the 2015-16 base
from January 2020 (one of those appears under two wordings, so 52 item ids). An item id
carries its basket, because units and package sizes change between them (wheat flour
10 kg then 20 kg; cooking oil 2.5 litres then 5), so a series is an item id in a city,
never a commodity name across the break. Needs duckdb.
"""
import argparse
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parents[2]
PROVINCE = {
    'Islamabad': 'Islamabad Capital Territory',
    'Rawalpindi': 'Punjab', 'Gujranwala': 'Punjab', 'Sialkot': 'Punjab', 'Lahore': 'Punjab',
    'Faisalabad': 'Punjab', 'Sargodha': 'Punjab', 'Multan': 'Punjab', 'Bahawalpur': 'Punjab',
    'Karachi': 'Sindh', 'Hyderabad': 'Sindh', 'Sukkur': 'Sindh', 'Larkana': 'Sindh',
    'Peshawar': 'Khyber Pakhtunkhwa', 'Bannu': 'Khyber Pakhtunkhwa',
    'Quetta': 'Balochistan', 'Khuzdar': 'Balochistan',
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--raw', default=str(REPO.parent / 'raw_data' / 'pbs_spi_full_series_2019_2026'))
    ap.add_argument('--out', default=str(REPO / 'app' / 'data' / 'warehouse'))
    a = ap.parse_args()
    src = (Path(a.raw) / 'pbs_monthly_prices_all_cities_2019-2026.csv').as_posix()
    out = Path(a.out)

    con = duckdb.connect()
    con.execute('SET threads TO 1')
    con.execute(f"""CREATE TABLE raw AS SELECT * FROM read_csv('{src}', header=true, all_varchar=true,
                    quote='"', escape='"', sample_size=-1)""")
    con.execute('CREATE TABLE prov(city TEXT, province TEXT)')
    con.executemany('INSERT INTO prov VALUES (?, ?)', list(PROVINCE.items()))

    missing = con.sql('SELECT DISTINCT city FROM raw WHERE city NOT IN (SELECT city FROM prov)').fetchall()
    assert not missing, f'cities without a province: {missing}'
    dup = con.sql('SELECT count(*) FROM (SELECT month, item_id, city FROM raw GROUP BY ALL HAVING count(*) > 1)').fetchone()[0]
    assert dup == 0, f'{dup} duplicate month-item-city rows'
    odd = con.sql("""SELECT count(*) FROM raw WHERE (price_status = 'reported') <> (price_pkr IS NOT NULL AND price_pkr <> '')""").fetchone()[0]
    assert odd == 0, f'{odd} rows where price_status and the price disagree'

    con.execute("""CREATE TABLE city_prices_monthly AS
        SELECT r.month, r.item_id, r.basket, r.commodity, r.description, r.unit,
               r.city, p.province,
               TRY_CAST(nullif(r.price_pkr, '') AS DOUBLE) AS price_pkr, r.price_status,
               TRY_CAST(nullif(r.national_average_price_pkr, '') AS DOUBLE) AS national_average_price_pkr,
               TRY_CAST(nullif(r.national_mom_pct, '') AS DOUBLE) AS national_mom_pct,
               TRY_CAST(nullif(r.national_yoy_pct, '') AS DOUBLE) AS national_yoy_pct,
               CAST(r.source_item_number AS INTEGER) AS source_item_number, r.source_id, r.source_url
        FROM raw r JOIN prov p USING (city)
        ORDER BY r.item_id, r.city, r.month""")
    lost = con.sql("""SELECT count(*) FROM raw r JOIN city_prices_monthly t USING (month, item_id, city)
                      WHERE nullif(r.price_pkr, '') IS NOT NULL AND t.price_pkr IS NULL""").fetchone()[0]
    assert lost == 0, f'{lost} prices did not read as numbers'

    con.execute("""CREATE TABLE city_price_items AS
        SELECT item_id, basket, any_value(commodity) AS commodity, any_value(description) AS description,
               any_value(unit) AS unit, min(month) AS first_month, max(month) AS last_month,
               count(DISTINCT month) AS months, count(DISTINCT city) AS cities,
               count(price_pkr) AS prices_published,
               count(*) FILTER (WHERE price_pkr IS NULL) AS prices_blank
        FROM city_prices_monthly GROUP BY item_id, basket ORDER BY basket, item_id""")
    one = con.sql("""SELECT count(*) FROM (SELECT item_id FROM city_prices_monthly GROUP BY item_id
                     HAVING count(DISTINCT unit) > 1 OR count(DISTINCT description) > 1)""").fetchone()[0]
    assert one == 0, f'{one} item ids carry more than one unit or description'

    out.mkdir(parents=True, exist_ok=True)
    for t in ('city_prices_monthly', 'city_price_items'):
        p = out / f'{t}.parquet'
        con.execute(f"COPY {t} TO '{p.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 12)")
        n = con.sql(f'SELECT count(*) FROM {t}').fetchone()[0]
        print(f'  {t:22s} {n:>7,} rows  {p.stat().st_size/1e3:7.1f} KB')
    print(con.sql("""SELECT min(month) AS first, max(month) AS last, count(DISTINCT month) AS months,
                            count(DISTINCT city) AS cities, count(DISTINCT item_id) AS item_ids,
                            count(price_pkr) AS published, count(*) - count(price_pkr) AS blank
                     FROM city_prices_monthly""").df().to_string(index=False))


if __name__ == '__main__':
    main()
