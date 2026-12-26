"""unit_scale: the same quantity in two SBP datasets must come out the same in rupees or dollars."""
import importlib.util
import unittest
from pathlib import Path

import duckdb

REPO = Path(__file__).resolve().parents[1]
W = REPO / "app" / "data" / "warehouse"
spec = importlib.util.spec_from_file_location("sbp_units", REPO / "etl" / "sbp_units.py")
units = importlib.util.module_from_spec(spec)
spec.loader.exec_module(units)

# (series, series, date, tolerance): two datasets' versions of about the same thing
PAIRS = [
    ("CENGOVTD_M%CGD00010", "PKDLP_Q%PDLS00010", "2026-06-30", .01),   # government domestic debt
    ("PKDLP_Q%PDLS00250", "PF_SPF_Y%Gross Domestic Product", "2025-06-30", .05),
    ("BAM_M2_Q%M000070", "BAM_DCS_M%DCS002700", "2026-06-30", .05),    # broad money
    ("BAM_M3_M%M2", "BAM_M2_Q%M000070", "2026-06-30", .05),
    ("PDL_NSSOA_M%Total Outstanding Amount", "CENGOVTD_M%CGD00300", "2026-06-30", .35),
    ("ASTQLTYB_Q%Gross Advances of the Banks", "SGADVNPL_Q%Total Advances", "2025-06-30", .01),
    ("ES_SWR_M%Workers Remittances", "BOP_WR_M%Total Cash inflow%", "2026-06-30", .10),
    ("BOP_MRECCG_M%Total Imports as Per BOP", "BOP_XMGS_M%Imports of Goods and Services-Total", "2026-06-30", .35),
    ("EXT_PAKRES_M%Total SBP Reserves", "BOP_BPM6SUM_M%SBP Gross Reserves", "2026-09-30", .15),
    ("BOP_XRECCG_M%Total Export as per BOP", "BOP_XMGS_M%Exports of Goods and Services-Total", "2026-09-30", .35),
    ("BAM_ADVDEP_HY%Total Outstanding Deposits from all Pakistan", "BAM_M2_Q%M000030", "2023-06-30", .2),
    # not the same quantity, but a slip of a thousand would show: provincial against all
    # government revenue, one quarter's GDP against the year's, money into RDAs against reserves
    ("PF_CPRE_Y%Consolidated Provincial Total Revenue", "PF_SPF_Y%Total Revenue%", "2024-06-30", .9),
    ("RS_QGDP1516_Q%Gross Domestic Product (T%", "RLS_PAKGDP15_Y%Gross Domestic Product (T%", "2026-06-30", .9),
    ("ES_KSORDA_M%Total Funds Received%", "BOP_BPM6SUM_M%SBP Gross Reserves", "2026-09-30", .9),
]


class Scale(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.con = duckdb.connect()
        cls.con.execute(f"CREATE VIEW c AS SELECT * FROM '{(W / 'sbp_series_catalog.parquet').as_posix()}'")
        cls.con.execute(f"CREATE VIEW o AS SELECT * FROM '{(W / 'sbp_observations.parquet').as_posix()}'")

    def value(self, pattern, day):
        rows = self.con.execute(
            "SELECT o.value, c.unit_scale FROM o JOIN c USING (series_key) WHERE o.obs_date = CAST(? AS DATE) "
            "AND (c.series_key LIKE '%' || ? OR c.dataset_code || ' ' || c.series_name LIKE '%' || ?) "
            "AND c.unit IN ('PKR', 'USD') AND o.value IS NOT NULL", [day, pattern, pattern]).fetchall()
        self.assertTrue(rows, f"nothing matches {pattern} on {day}")
        return max(v * units.FACTOR[s] for v, s in rows)

    def test_same_quantity_same_size(self):
        for a, b, day, tol in PAIRS:
            x, y = self.value(a, day), self.value(b, day)
            self.assertLess(abs(x / y - 1), tol, f"{a} is {x:.3g}, {b} is {y:.3g}")

    def test_table_matches_the_list(self):
        got = dict(self.con.sql("SELECT dataset_code, any_value(unit_scale) FROM c WHERE unit IN ('PKR', 'USD') "
                                "AND unit_scale IS NOT NULL GROUP BY 1").fetchall())
        self.assertEqual(got, units.SCALE)
        self.assertEqual(self.con.execute("SELECT count(*) FROM c WHERE unit_scale IS NOT NULL "
                                      "AND unit NOT IN ('PKR', 'USD')").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
