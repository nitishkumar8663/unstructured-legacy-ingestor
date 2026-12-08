import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor import csvnorm, pdfparse
from ingestor.pipeline import _load_raw
from ingestor.transforms import run_transforms

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIXTURES = os.path.join(ROOT, "fixtures")


class TestTransforms(unittest.TestCase):
    def test_e7_sql_transforms(self):
        csv_result = csvnorm.normalise_csv(
            os.path.join(FIXTURES, "customers_messy.csv"))
        invoice = pdfparse.parse_invoice(pdfparse.extract_text(
            os.path.join(FIXTURES, "invoice_text.pdf")))
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "test.db")
            _load_raw(db_path, csv_result["records"], invoice)
            applied = run_transforms(db_path)
            self.assertEqual(applied, ["001_customers_typed.sql",
                                       "002_invoices_typed.sql",
                                       "003_customers_enriched.sql"])
            self.assertEqual(run_transforms(db_path), [])
            conn = sqlite3.connect(db_path)
            count = conn.execute(
                "SELECT COUNT(*) FROM customers").fetchone()[0]
            self.assertEqual(count, 10)
            total = conn.execute(
                "SELECT invoiced_total FROM customers_enriched "
                "WHERE customer_id = 'CUS-002'").fetchone()[0]
            self.assertAlmostEqual(total, 1247.50)
            lines = conn.execute(
                "SELECT COUNT(*) FROM invoice_lines").fetchone()[0]
            self.assertEqual(lines, 3)
            conn.close()


if __name__ == "__main__":
    unittest.main()
