import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor import csvnorm
from ingestor.vectorstore import ChunkedVectorStore, chunk_text, record_text

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIXTURES = os.path.join(ROOT, "fixtures")


class TestVectorStore(unittest.TestCase):
    def test_chunking(self):
        self.assertEqual(chunk_text("short text"), ["short text"])
        self.assertEqual(chunk_text(""), [])
        chunks = chunk_text("word " * 200)
        self.assertGreater(len(chunks), 1)

    def test_e8_keyword_search(self):
        csv_result = csvnorm.normalise_csv(
            os.path.join(FIXTURES, "customers_messy.csv"))
        with tempfile.TemporaryDirectory() as tmp:
            store = ChunkedVectorStore(os.path.join(tmp, "store.db"))
            for r in csv_result["records"]:
                store.add_record("csv", r["customer_id"],
                                 record_text("csv", r))
            self.assertGreaterEqual(store.chunk_count(), 10)
            hits = store.search("overdue balance")
            ids = {h["source_id"] for h in hits}
            self.assertIn("CUS-004", ids)
            self.assertEqual(store.search("zzzznope"), [])
            store.close()


if __name__ == "__main__":
    unittest.main()
