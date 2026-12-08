import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor import csvnorm, mainframe, reconcile
from ingestor.pipeline import run_pipeline

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIXTURES = os.path.join(ROOT, "fixtures")


def stub_ocr(pdf_path):
    with open(os.path.join(FIXTURES,
                           "scanned_invoice_ground_truth.txt")) as fh:
        return [{"text": fh.read(), "seconds": 0.0}]


class TestReconcile(unittest.TestCase):
    def test_e9_reconciliation(self):
        csv_result = csvnorm.normalise_csv(
            os.path.join(FIXTURES, "customers_messy.csv"))
        with open(os.path.join(FIXTURES, "cobol_export.txt")) as fh:
            cobol = mainframe.parse_cobol_export(fh.read())["records"]
        mismatches = reconcile.find_balance_mismatches(
            csv_result["records"], cobol)
        self.assertEqual(len(mismatches), 1)
        self.assertEqual(mismatches[0]["key"], "CUS-004")
        counts = {"csv_source": 12, "csv_target": 10, "csv_rejected": 2,
                  "cobol_source": 8, "cobol_target": 8,
                  "db2_source": 5, "db2_target": 5,
                  "pdf_lines_source": 3, "pdf_lines_target": 3}
        report = reconcile.build_report(counts, mismatches)
        self.assertTrue(report["balanced"])
        self.assertEqual(report["mismatch_count"], 1)


class TestPipeline(unittest.TestCase):
    def test_e11_pipeline_with_stub_ocr(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = run_pipeline(base_dir=ROOT, out_dir=tmp,
                                  ocr_fn=stub_ocr)
            self.assertEqual(report["counts"]["csv_source"], 12)
            self.assertEqual(report["counts"]["csv_target"], 10)
            self.assertEqual(report["counts"]["cobol_source"], 8)
            self.assertEqual(report["counts"]["db2_source"], 5)
            self.assertEqual(report["counts"]["pdf_lines_source"], 3)
            self.assertEqual(report["mismatch_count"], 3)
            keys = {(m["source"], m["key"]) for m in report["mismatches"]}
            self.assertIn(("cobol-vs-csv", "CUS-004"), keys)
            self.assertTrue(report["balanced"])
            self.assertTrue(report["trailer_count_matches"])
            self.assertTrue(report["scanned_pdf_routed_to_ocr"])
            self.assertTrue(report["ocr_invoice_matches_text_pdf"])
            self.assertGreaterEqual(report["chunks"], 10)
            self.assertTrue(os.path.exists(
                os.path.join(tmp, "reconciliation.md")))
            self.assertTrue(os.path.exists(
                os.path.join(tmp, "reconciliation.json")))


if __name__ == "__main__":
    unittest.main()
