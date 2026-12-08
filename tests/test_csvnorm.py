import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor import csvnorm

FIXTURES = os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "fixtures")


class TestCsvNorm(unittest.TestCase):
    def test_e1_messy_csv(self):
        result = csvnorm.normalise_csv(
            os.path.join(FIXTURES, "customers_messy.csv"))
        self.assertEqual(result["columns"], [
            "customer_id", "name", "email", "signup_date",
            "balance_gbp", "status"])
        self.assertEqual(result["dropped_columns"], ["Balance (GBP)"])
        self.assertEqual(len(result["records"]), 10)
        self.assertEqual(result["skipped_blank"], 1)
        self.assertEqual(len(result["errors"]), 2)
        reasons = " ".join(e["reason"] for e in result["errors"])
        self.assertIn("not-a-number", reasons)
        self.assertIn("duplicate customer_id CUS-004", reasons)
        by_id = {r["customer_id"]: r for r in result["records"]}
        self.assertEqual(by_id["CUS-001"]["balance_gbp"], 1250.00)
        self.assertEqual(by_id["CUS-001"]["signup_date"], "2021-03-15")
        self.assertEqual(by_id["CUS-002"]["signup_date"], "2021-04-15")
        self.assertEqual(by_id["CUS-003"]["signup_date"], "2021-05-20")
        self.assertEqual(by_id["CUS-003"]["balance_gbp"], 2300.75)
        self.assertEqual(by_id["CUS-005"]["status"], "closed")
        self.assertEqual(by_id["CUS-009"]["balance_gbp"], 3410.10)


if __name__ == "__main__":
    unittest.main()
