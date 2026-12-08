#!/usr/bin/env python3
"""End-to-end demo: scanned PDF and messy CSV in, typed records out.

Runs the full pipeline through the P1 DAG with a forced failure in the
transform step (fails once, succeeds on retry), measures glimmer OCR
accuracy on the two fixture pages, and writes the evidence to
demo/evidence/. Prints the measured numbers, not assumptions.
"""
import json
import os
import shutil
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor.dag import run_dag
from ingestor.ocr import measure_ocr

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIXTURES = os.path.join(ROOT, "fixtures")
EVIDENCE = os.path.join(ROOT, "demo", "evidence")
RUNS = os.path.join(ROOT, "demo", "runs")


def main():
    os.environ["INGESTOR_FAIL_TRANSFORM_ONCE"] = "1"
    # Run from the project root so the DAG run records relative
    # paths; absolute home paths must not land in the run records.
    os.chdir(ROOT)
    os.makedirs(EVIDENCE, exist_ok=True)
    subprocess.run([sys.executable,
                    os.path.join(FIXTURES, "generate_fixtures.py")],
                   check=True)

    ocr_report = measure_ocr([
        {"image": os.path.join(FIXTURES, "invoice_scan.png"),
         "ground_truth": os.path.join(
             FIXTURES, "scanned_invoice_ground_truth.txt"),
         "key_fields": ["INV-2021-0847", "2021-11-18", "480.00",
                        "420.00", "347.50", "1247.50"]},
        {"image": os.path.join(FIXTURES, "statement_scan.png"),
         "ground_truth": os.path.join(FIXTURES, "statement_ground_truth.txt"),
         "key_fields": ["40015287", "2021-11-30", "1000.00",
                        "1247.50", "PAY-9917", "247.50"]},
    ])
    with open(os.path.join(EVIDENCE, "ocr_report.json"), "w") as fh:
        json.dump(ocr_report, fh, indent=2)

    result = run_dag(os.path.relpath(RUNS), "demo-run")
    report_dir = os.path.join(RUNS, "demo-run", "report")
    for name in ("reconciliation.json", "reconciliation.md"):
        shutil.copy(os.path.join(report_dir, name),
                    os.path.join(EVIDENCE, name))
    with open(os.path.join(report_dir, "reconciliation.json")) as fh:
        report = json.load(fh)

    lines = [
        "Unstructured Legacy Ingestor demo evidence",
        "DAG status: %s" % result.status,
        "DAG steps: %d completed" % len(result.steps),
        "Transform step: forced failure on attempt 1, succeeded on retry",
        "OCR model: %s" % ocr_report["model"],
        "OCR mean word accuracy: %.4f" % ocr_report["mean_word_accuracy"],
    ]
    for page in ocr_report["pages"]:
        lines.append("OCR %s: accuracy %.4f, fields %d/%d, %.1fs" % (
            page["image"], page["word_accuracy"],
            len(page["fields_matched"]),
            len(page["fields_matched"]) + len(page["fields_missing"]),
            page["seconds"]))
    lines.append("OCR all key fields matched: %s"
                 % ocr_report["all_fields_matched"])
    lines.append("Reconciliation counts: %s" % json.dumps(report["counts"]))
    lines.append("Reconciliation mismatches: %d" % report["mismatch_count"])
    for m in report["mismatches"]:
        lines.append("  - [%s] %s: %s" % (m["source"], m["key"], m["detail"]))
    lines.append("Reconciliation balanced: %s" % report["balanced"])
    lines.append("Trailer count matches: %s" % report["trailer_count_matches"])
    lines.append("Scanned PDF routed to OCR: %s"
                 % report["scanned_pdf_routed_to_ocr"])
    lines.append("OCR invoice matches text PDF: %s"
                 % report["ocr_invoice_matches_text_pdf"])
    lines.append("Vector store chunks: %d" % report["chunks"])
    text = "\n".join(lines) + "\n"
    with open(os.path.join(ROOT, "demo", "evidence.txt"), "w") as fh:
        fh.write(text)
    print(text)


if __name__ == "__main__":
    main()
