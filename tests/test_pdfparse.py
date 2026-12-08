import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor import pdfparse

FIXTURES = os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "fixtures")


class TestPdfParse(unittest.TestCase):
    def test_e4_text_pdf(self):
        path = os.path.join(FIXTURES, "invoice_text.pdf")
        invoice = pdfparse.parse_invoice(pdfparse.extract_text(path))
        self.assertIsNotNone(invoice)
        self.assertEqual(invoice["invoice_number"], "INV-2021-0847")
        self.assertEqual(invoice["invoice_date"], "2021-11-18")
        self.assertEqual(len(invoice["lines"]), 3)
        self.assertEqual(invoice["lines"][0]["description"], "Widget A")
        self.assertEqual(invoice["lines"][0]["amount"], 480.00)
        self.assertEqual(invoice["lines"][2]["amount"], 347.50)
        self.assertEqual(invoice["total"], 1247.50)

    def test_e5_scanned_pdf_detection(self):
        scanned = os.path.join(FIXTURES, "scanned_invoice.pdf")
        text = os.path.join(FIXTURES, "invoice_text.pdf")
        self.assertTrue(pdfparse.is_scanned(scanned))
        self.assertFalse(pdfparse.is_scanned(text))
        self.assertEqual(pdfparse.extract_text(scanned).strip(), "")
        self.assertIsNone(pdfparse.parse_invoice(""))


if __name__ == "__main__":
    unittest.main()
