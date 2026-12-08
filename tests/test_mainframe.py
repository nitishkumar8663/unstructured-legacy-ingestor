import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor import mainframe

FIXTURES = os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "fixtures")


class TestMainframe(unittest.TestCase):
    def test_e2_cobol_export(self):
        with open(os.path.join(FIXTURES, "cobol_export.txt")) as fh:
            parsed = mainframe.parse_cobol_export(fh.read())
        self.assertEqual(parsed["header"]["system"], "LEGACY-CUST-SYS")
        self.assertEqual(len(parsed["records"]), 8)
        self.assertEqual(parsed["trailer_count"], 8)
        self.assertEqual(parsed["trailer_count"], len(parsed["records"]))
        first = parsed["records"][0]
        self.assertEqual(first["customer_id"], "CUS-001")
        self.assertEqual(first["name"], "Alice Merchant")
        self.assertEqual(first["balance_gbp"], 1250.00)
        self.assertEqual(first["signup_date"], "20210315")

    def test_e3_mock_connectors_same_interface(self):
        key_sets = []
        for cls, path in (
                (mainframe.MockVSAMConnector, "cobol_export.txt"),
                (mainframe.MockDB2Connector, "mainframe_customers.json")):
            conn = cls(os.path.join(FIXTURES, path))
            self.assertTrue(conn.name.startswith("mock-"))
            info = conn.connect()
            self.assertTrue(info["mock"])
            rows = conn.query("customers")
            self.assertTrue(rows)
            key_sets.append(set(rows[0].keys()))
            with self.assertRaises(ValueError):
                conn.query("no_such_table")
            conn.close()
        self.assertEqual(key_sets[0], key_sets[1])
        self.assertEqual(key_sets[0], {"customer_id", "name", "balance_gbp",
                                       "status", "signup_date"})
        vsam = mainframe.MockVSAMConnector(
            os.path.join(FIXTURES, "cobol_export.txt"))
        with self.assertRaises(RuntimeError):
            vsam.query("customers")


if __name__ == "__main__":
    unittest.main()
