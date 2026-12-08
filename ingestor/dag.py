"""Orchestration DAG for the ingest pipeline, on agentic P1's engine.

Airflow is not installed on the Spark and is too heavy for this box.
The orchestrator is therefore agentic P1's durable agent state machine
(agentic-projects/project-01-durable-agent-state-machine),
which already does DAG workflows with atomic checkpointing, crash
recovery and exponential-backoff retries. This module only defines the
seven pipeline steps on top of it. Nothing about P1 is reimplemented.
"""
import os
import sqlite3
import sys

_PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# P1 lives in the sibling agentic-projects tree. Resolve it relative
# to this repo, never as an absolute home path.
_P1_DIR = os.path.join(
    os.path.dirname(os.path.dirname(_PROJECT_DIR)),
    "agentic-projects", "project-01-durable-agent-state-machine")
if _P1_DIR not in sys.path:
    sys.path.insert(0, _P1_DIR)

from dasm import Runner, Step, Workflow  # noqa: E402

from . import csvnorm, mainframe, pdfparse, reconcile  # noqa: E402
from .ocr import ocr_pdf  # noqa: E402
from .pipeline import _load_raw  # noqa: E402
from .transforms import run_transforms  # noqa: E402
from .vectorstore import ChunkedVectorStore, record_text  # noqa: E402

PROJECT_DIR = _PROJECT_DIR
FIXTURES = os.path.join(PROJECT_DIR, "fixtures")


def _ingest_csv(ctx):
    result = csvnorm.normalise_csv(os.path.join(FIXTURES, "customers_messy.csv"))
    return {"records": result["records"],
            "errors": result["errors"],
            "skipped_blank": result["skipped_blank"],
            "columns": result["columns"]}


def _ingest_mainframe(ctx):
    vsam = mainframe.MockVSAMConnector(os.path.join(FIXTURES, "cobol_export.txt"))
    vsam.connect()
    cobol = vsam.query("customers")
    trailer = vsam.trailer_count()
    vsam.close()
    db2 = mainframe.MockDB2Connector(
        os.path.join(FIXTURES, "mainframe_customers.json"))
    db2.connect()
    db2_rows = db2.query("customers")
    db2.close()
    return {"cobol": cobol, "db2": db2_rows,
            "trailer_count_matches": trailer == len(cobol)}


def _parse_pdf(ctx):
    text = pdfparse.extract_text(os.path.join(FIXTURES, "invoice_text.pdf"))
    invoice = pdfparse.parse_invoice(text)
    return {"invoice": invoice}


def _ocr_scan(ctx):
    scanned_pdf = os.path.join(FIXTURES, "scanned_invoice.pdf")
    scanned = pdfparse.is_scanned(scanned_pdf)
    if os.environ.get("INGESTOR_OCR_STUB") == "1":
        with open(os.path.join(
                FIXTURES, "scanned_invoice_ground_truth.txt")) as fh:
            text = fh.read()
        pages = [{"text": text, "seconds": 0.0, "page": "stub"}]
    else:
        pages = ocr_pdf(scanned_pdf)
        text = "\n".join(p["text"] for p in pages)
    invoice = pdfparse.parse_invoice(text)
    return {"scanned": scanned, "ocr_invoice": invoice,
            "seconds": sum(p["seconds"] for p in pages)}


def _transform(ctx):
    if (os.environ.get("INGESTOR_FAIL_TRANSFORM_ONCE") == "1"
            and ctx["attempt"] == 1):
        raise RuntimeError("forced failure: transform step, attempt 1")
    run_dir = ctx["run_dir"]
    db_path = os.path.join(str(run_dir), "ingestor.db")
    results = ctx["results"]
    _load_raw(db_path, results["ingest_csv"]["records"],
              results["parse_pdf"]["invoice"])
    applied = run_transforms(db_path)
    return {"db_path": db_path, "applied": applied}


def _vector_store(ctx):
    results = ctx["results"]
    db_path = results["transform"]["db_path"]
    store = ChunkedVectorStore(db_path)
    for r in results["ingest_csv"]["records"]:
        store.add_record("csv", r["customer_id"], record_text("csv", r))
    for r in results["ingest_mainframe"]["cobol"]:
        store.add_record("cobol", r["customer_id"], record_text("cobol", r))
    for r in results["ingest_mainframe"]["db2"]:
        store.add_record("db2", r["customer_id"], record_text("db2", r))
    invoice = results["parse_pdf"]["invoice"]
    if invoice is not None:
        store.add_record("invoice", invoice["invoice_number"],
                         record_text("invoice", invoice))
    count = store.chunk_count()
    store.close()
    return {"chunks": count}


def _reconcile(ctx):
    results = ctx["results"]
    csv_result = results["ingest_csv"]
    cobol = results["ingest_mainframe"]["cobol"]
    mismatches = [
        {"source": "csv", "key": "row %d" % e["row"], "detail": e["reason"]}
        for e in csv_result["errors"]
    ]
    mismatches.extend(reconcile.find_balance_mismatches(
        csv_result["records"], cobol))
    counts = {
        "csv_source": len(csv_result["records"]) + len(csv_result["errors"]),
        "csv_target": len(csv_result["records"]),
        "csv_rejected": len(csv_result["errors"]),
        "cobol_source": len(cobol),
        "cobol_target": len(cobol),
        "db2_source": len(results["ingest_mainframe"]["db2"]),
        "db2_target": len(results["ingest_mainframe"]["db2"]),
        "pdf_lines_source": len(results["parse_pdf"]["invoice"]["lines"]),
        "pdf_lines_target": len(results["parse_pdf"]["invoice"]["lines"]),
    }
    report = reconcile.build_report(counts, mismatches)
    report["trailer_count_matches"] = results["ingest_mainframe"][
        "trailer_count_matches"]
    report["scanned_pdf_routed_to_ocr"] = results["ocr_scan"]["scanned"]
    report["ocr_invoice_matches_text_pdf"] = (
        results["ocr_scan"]["ocr_invoice"] is not None
        and results["ocr_scan"]["ocr_invoice"]["invoice_number"]
        == results["parse_pdf"]["invoice"]["invoice_number"])
    report["chunks"] = results["vector_store"]["chunks"]
    out_dir = os.path.join(str(ctx["run_dir"]), "report")
    reconcile.write_report(report, out_dir)
    return {"report": report, "report_dir": out_dir}


def build_workflow():
    """The seven-step ingest DAG. The transform step retries up to 3
    times with backoff; a forced failure (env INGESTOR_FAIL_TRANSFORM_ONCE=1)
    fails attempt 1 and succeeds on retry, which is what the demo proves."""
    return Workflow("legacy-ingest", [
        Step("ingest_csv", _ingest_csv),
        Step("ingest_mainframe", _ingest_mainframe),
        Step("parse_pdf", _parse_pdf, depends_on=("ingest_csv",)),
        Step("ocr_scan", _ocr_scan, depends_on=("parse_pdf",)),
        Step("transform", _transform, depends_on=("ingest_csv", "parse_pdf"),
             max_attempts=3, base_delay=0.5, backoff_factor=2.0),
        Step("vector_store", _vector_store,
             depends_on=("transform", "ingest_mainframe")),
        Step("reconcile", _reconcile,
             depends_on=("vector_store", "ocr_scan")),
    ])


def run_dag(runs_dir, run_id):
    """Run the DAG end to end. Returns the P1 RunResult."""
    runner = Runner(build_workflow(), runs_dir)
    return runner.run(run_id=run_id)
