"""trade_hs8 against the PBS files: the known faults, and the published table."""
import json
import sys
import unittest
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "etl"))
import trade_corrections as correction

TABLE = f"'{(REPO / 'app/data/warehouse/trade_hs8.parquet').as_posix()}'"


class TradeCorrectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.con = duckdb.connect()

    def value(self, direction, year, hs8, country=None, column="fy_value_kpkr"):
        rows = self.con.execute(
            f"SELECT {column} FROM {TABLE} WHERE direction = ? AND fiscal_year = ? AND hs8 = ? "
            "AND country IS NOT DISTINCT FROM ?", [direction, year, hs8, country]).fetchall()
        self.assertEqual(len(rows), 1, (direction, year, hs8, country))
        return rows[0][0]

    def test_published_table_agrees_with_pbs_and_with_itself(self):
        gaps = correction.check(self.con, TABLE)
        self.assertEqual(len(gaps), 26)
        self.assertLess(max(abs(g) for pair in gaps.values() for g in pair), 1000)

    def test_no_stray_rows_remain(self):
        n = self.con.execute(f"SELECT count(*) FROM {TABLE} WHERE country LIKE 'G R A N D%' "
                             "OR country LIKE '---%' OR regexp_matches(country, '^[0-9]')").fetchone()[0]
        self.assertEqual(n, 0)

    def test_lng_total_is_the_total_and_not_a_country(self):
        self.assertEqual(self.value("import", "2021-22", "27111100"), 898843462)
        self.assertEqual(self.value("import", "2021-22", "27111100", "Algeria"), 15603480)
        self.assertEqual(self.value("import", "2023-24", "27111100"), 1114547816)
        self.assertEqual(self.value("import", "2023-24", "27111100", "Egypt(U.A.R.)"), 15053794)

    def test_joined_columns_are_split(self):
        self.assertEqual(self.value("import", "2016-17", "08081000"), 3688963)
        self.assertEqual(self.value("import", "2017-18", "27111910"), 29472449)
        self.assertEqual(self.value("import", "2017-18", "27111910", column="month_value_kpkr"), 1494925)

    def test_products_with_a_number_in_the_name_are_products(self):
        self.assertEqual(self.value("import", "2022-23", "29034500"), 1439852)
        self.assertEqual(self.value("import", "2022-23", "19019090"), 5246925)

    def test_published_table_is_a_fixed_point(self):
        correction.apply(self.con, TABLE, "again")
        for a, b in ((TABLE, "again"), ("again", TABLE)):
            n = self.con.execute(f"SELECT count(*) FROM (SELECT * FROM {a} EXCEPT ALL SELECT * FROM {b})")
            self.assertEqual(n.fetchone()[0], 0)

    def test_a_wrong_total_fails_the_check(self):
        self.con.execute(f"CREATE OR REPLACE TEMP TABLE bad AS SELECT * FROM {TABLE}")
        self.con.execute("UPDATE bad SET fy_value_kpkr = 15603480 WHERE direction = 'import' "
                         "AND fiscal_year = '2021-22' AND hs8 = '27111100' AND country IS NULL")
        with self.assertRaisesRegex(ValueError, "import 2021-22"):
            correction.check(self.con, "bad")

    def test_charts_are_built_from_the_published_table(self):
        sys.path.insert(0, str(REPO / "etl/economy"))
        import build_trade_detail_payload as payload
        text = payload.JS.read_text(encoding="utf-8")
        econ = {k: json.loads(text[a:b]) for k, (a, b) in payload.top_level_spans(text).items()}
        new = payload.build(econ, payload.TABLE)
        for block in payload.BLOCKS:
            self.assertEqual(list(payload.differences(econ[block], new[block], block))[:5], [])


if __name__ == "__main__":
    unittest.main()
