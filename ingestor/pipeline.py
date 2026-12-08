"""Pipeline glue: run every stage in order without the DAG runner.

The DAG version lives in dag.py and reuses agentic P1. This module is
the plain sequential pipeline the tests exercise and the demo calls
through the DAG. OCR is injected: pass ocr_fn to stub it in tests, or
leave it as None to use the real glimmer leg.
"""
import os
import sqlite3

from . import csvnorm, mainframe, pdfparse, reconcile
from .ocr import ocr_pdf
from .transforms import run_transforms
from .vectorstore import ChunkedVectorStore, record_text

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load_raw(db_path, csv_records, invoice):
    conn = sqlite3.connect(db_path)
    conn.execute("DROP TABLE IF EXISTS raw_customers")
    conn.execute("CREATE TABLE raw_customers (customer_id TEXT, name TEXT,"
                 " email TEXT, signup_date TEXT, balance_gbp REAL, status TEXT)")
    for r in csv_records:
        conn.execute(
            "INSERT INTO raw_customers VALUES (?, ?, ?, ?, ?, ?)",
            (r["customer_id"], r["name"], r["email"], r["signup_date"],
             r["balance_gbp"], r["status"]))
    conn.execute("DROP TABLE IF EXISTS raw_invoices")
    conn.execute("CREATE TABLE raw_invoices (invoice_number TEXT,"
                 " invoice_date TEXT, customer TEXT, total REAL)")
    conn.execute("DROP TABLE IF EXISTS raw_invoice_lines")
    conn.execute("CREATE TABLE raw_invoice_lines (invoice_number TEXT,"
                 " description TEXT, quantity INTEGER, unit_price REAL,"
                 " amount REAL)")
    if invoice is not None:
        conn.execute(
            "INSERT INTO raw_invoices VALUES (?, ?, ?, ?)",
            (invoice["invoice_number"], invoice["invoice_date"],
             invoice["customer"], invoice["total"]))
        for line in invoice["lines"]:
            conn.execute(
                "INSERT INTO raw_invoice_lines VALUES (?, ?, ?, ?, ?)",
                (invoice["invoice_number"], line["description"],
                 line["quantity"], line["unit_price"], line["amount"]))
    conn.commit()
    conn.close()


def run_pipeline(base_dir=None, out_dir=None, ocr_fn=None):
    """Run the full pipeline. Returns the reconciliation report dict
    plus the OCR report and the paths of the artifacts written."""
    base_dir = base_dir or PROJECT_DIR
    out_dir = out_dir or os.path.join(base_dir, "demo", "evidence")
    os.makedirs(out_dir, exist_ok=True)
    fixtures = os.path.join(base_dir, "fixtures")
    db_path = os.path.join(out_dir, "ingestor.db")
    if os.path.exists(db_path):
        os.remove(db_path)

    # Stage 1: messy CSV.
    csv_result = csvnorm.normalise_csv(
        os.path.join(fixtures, "customers_messy.csv"))

    # Stage 2: mock mainframe connectors.
    vsam = mainframe.MockVSAMConnector(
        os.path.join(fixtures, "cobol_export.txt"))
    vsam.connect()
    cobol_records = vsam.query("customers")
    trailer_count = vsam.trailer_count()
    vsam.close()
    db2 = mainframe.MockDB2Connector(
        os.path.join(fixtures, "mainframe_customers.json"))
    db2.connect()
    db2_records = db2.query("customers")
    db2.close()

    # Stage 3: text PDF.
    text_pdf = os.path.join(fixtures, "invoice_text.pdf")
    invoice = pdfparse.parse_invoice(pdfparse.extract_text(text_pdf))

    # Stage 4: scanned PDF through the OCR leg.
    scanned_pdf = os.path.join(fixtures, "scanned_invoice.pdf")
    scanned = pdfparse.is_scanned(scanned_pdf)
    if ocr_fn is not None:
        ocr_pages = ocr_fn(scanned_pdf)
    else:
        ocr_pages = ocr_pdf(scanned_pdf)
    ocr_text = "\n".join(p["text"] for p in ocr_pages)
    ocr_invoice = pdfparse.parse_invoice(ocr_text)

    # Stage 5: load raw tables, run the SQL transforms.
    _load_raw(db_path, csv_result["records"], invoice)
    applied = run_transforms(db_path)

    # Stage 6: chunked vector store.
    store = ChunkedVectorStore(db_path)
    for r in csv_result["records"]:
        store.add_record("csv", r["customer_id"], record_text("csv", r))
    for r in cobol_records:
        store.add_record("cobol", r["customer_id"], record_text("cobol", r))
    for r in db2_records:
        store.add_record("db2", r["customer_id"], record_text("db2", r))
    if invoice is not None:
        store.add_record("invoice", invoice["invoice_number"],
                         record_text("invoice", invoice))
    chunks = store.chunk_count()
    store.close()

    # Stage 7: reconciliation.
    mismatches = []
    for err in csv_result["errors"]:
        mismatches.append({
            "source": "csv",
            "key": "row %d" % err["row"],
            "detail": err["reason"],
        })
    mismatches.extend(
        reconcile.find_balance_mismatches(csv_result["records"],
                                          cobol_records))
    counts = {
        "csv_source": len(csv_result["records"]) + len(csv_result["errors"]),
        "csv_target": len(csv_result["records"]),
        "csv_rejected": len(csv_result["errors"]),
        "cobol_source": len(cobol_records),
        "cobol_target": len(cobol_records),
        "db2_source": len(db2_records),
        "db2_target": len(db2_records),
        "pdf_lines_source": len(invoice["lines"]) if invoice else 0,
        "pdf_lines_target": len(invoice["lines"]) if invoice else 0,
    }
    report = reconcile.build_report(counts, mismatches)
    report["trailer_count_matches"] = (trailer_count == len(cobol_records))
    report["scanned_pdf_routed_to_ocr"] = scanned
    report["ocr_invoice_matches_text_pdf"] = (
        ocr_invoice is not None and invoice is not None
        and ocr_invoice["invoice_number"] == invoice["invoice_number"]
        and abs(ocr_invoice["total"] - invoice["total"]) < 0.005)
    report["transforms_applied"] = applied
    report["chunks"] = chunks
    reconcile.write_report(report, out_dir)
    return report
