import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor.ocr import measure_ocr

FIXTURES = os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "fixtures")

PAGES = [
    {
        "image": os.path.join(FIXTURES, "invoice_scan.png"),
        "ground_truth": os.path.join(
            FIXTURES, "scanned_invoice_ground_truth.txt"),
        "key_fields": ["INV-2021-0847", "2021-11-18", "480.00",
                       "420.00", "347.50", "1247.50"],
    },
    {
        "image": os.path.join(FIXTURES, "statement_scan.png"),
        "ground_truth": os.path.join(FIXTURES, "statement_ground_truth.txt"),
        "key_fields": ["40015287", "2021-11-30", "1000.00",
                       "1247.50", "PAY-9917", "247.50"],
    },
]


class TestOcr(unittest.TestCase):
    def test_e6_ocr_accuracy(self):
        report = measure_ocr(PAGES)
        print("\nOCR report: %s" % report)
        self.assertTrue(report["all_fields_matched"],
                        "missing fields: %s" % report)
        for page in report["pages"]:
            self.assertGreaterEqual(
                page["word_accuracy"], 0.90,
                "low accuracy on %s: %s" % (page["image"], report))


if __name__ == "__main__":
    unittest.main()
