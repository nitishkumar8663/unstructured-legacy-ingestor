import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor.dag import build_workflow, run_dag
from dasm import Runner

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TestDag(unittest.TestCase):
    def test_e10_dag_with_forced_failure_and_retry(self):
        os.environ["INGESTOR_OCR_STUB"] = "1"
        os.environ["INGESTOR_FAIL_TRANSFORM_ONCE"] = "1"
        try:
            with tempfile.TemporaryDirectory() as tmp:
                result = run_dag(tmp, "demo-run")
                self.assertEqual(result.status, "completed")
                self.assertEqual(len(result.steps), 7)
                ledger = open(os.path.join(
                    tmp, "demo-run", "ledger.jsonl")).read()
                self.assertIn("step_retry", ledger)
                self.assertIn("forced failure", ledger)
                self.assertIn("transform", ledger)
                report_path = os.path.join(
                    tmp, "demo-run", "report", "reconciliation.json")
                with open(report_path) as fh:
                    report = json.load(fh)
                self.assertEqual(report["mismatch_count"], 3)
                self.assertTrue(report["balanced"])
                resumed = Runner(build_workflow(), tmp).resume("demo-run")
                self.assertEqual(resumed.status, "completed")
        finally:
            os.environ.pop("INGESTOR_OCR_STUB", None)
            os.environ.pop("INGESTOR_FAIL_TRANSFORM_ONCE", None)


if __name__ == "__main__":
    unittest.main()
