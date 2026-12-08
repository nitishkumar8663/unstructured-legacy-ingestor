"""Frozen eval cases v2: Unstructured Legacy Ingestor.

100 cases: 70 dev (D01-D70) / 30 holdout (H01-H30). Each case is a
function that asserts one behaviour; a case passes only when every
check inside it passes. No case is weakened to make the numbers
pass.

D01-D11 are the v1 eval cases E1-E11, implemented as executable
checks. D12-D70 extend the same surface. H01-H30 are new scenarios
written for v2, never used to tune the code, built from different
synthetic inputs generated in-memory or in tmp.

OCR budget: at most 2 glimmer model calls per full eval run. The two
fixture pages are OCRed once, lazily, by _ocr_pages() (one
ocr_image call per page) and the text is reused by D06, D40 and
D42's live leg; D41 stubs the model call entirely. No other case
touches the model.

Run with: python3 eval/run_eval.py
"""
import json
import os
import sqlite3
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ingestor import csvnorm, mainframe, pdfparse, reconcile  # noqa: E402
from ingestor import ocr as ocr_mod  # noqa: E402
from ingestor.dag import build_workflow, run_dag  # noqa: E402
from ingestor.pipeline import _load_raw, run_pipeline  # noqa: E402
from ingestor.transforms import run_transforms  # noqa: E402
from ingestor.vectorstore import (  # noqa: E402
    ChunkedVectorStore, chunk_text, record_text, try_embed)
from dasm import Runner  # noqa: E402

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIXTURES = os.path.join(PROJECT_ROOT, "fixtures")
DEMO = os.path.join(PROJECT_ROOT, "demo")
EVIDENCE = os.path.join(DEMO, "evidence")

INVOICE_FIELDS = ["INV-2021-0847", "2021-11-18", "480.00",
                  "420.00", "347.50", "1247.50"]
STATEMENT_FIELDS = ["40015287", "2021-11-30", "1000.00",
                    "1247.50", "PAY-9917", "247.50"]

_OCR = None


def check(condition, detail=""):
    if not condition:
        raise AssertionError(detail or "check failed")


def _fixture_csv():
    return csvnorm.normalise_csv(
        os.path.join(FIXTURES, "customers_messy.csv"))


def _fixture_cobol():
    with open(os.path.join(FIXTURES, "cobol_export.txt")) as fh:
        return mainframe.parse_cobol_export(fh.read())


def _fixture_db2():
    conn = mainframe.MockDB2Connector(
        os.path.join(FIXTURES, "mainframe_customers.json"))
    conn.connect()
    rows = conn.query("customers")
    conn.close()
    return rows


def _fixture_invoice():
    return pdfparse.parse_invoice(pdfparse.extract_text(
        os.path.join(FIXTURES, "invoice_text.pdf")))


def _write_csv(tmp, text):
    path = os.path.join(tmp, "case.csv")
    with open(path, "w") as fh:
        fh.write(text)
    return path


def _write_text(tmp, name, text):
    path = os.path.join(tmp, name)
    with open(path, "w") as fh:
        fh.write(text)
    return path


def _ocr_pages():
    """OCR the two fixture pages exactly once per process (2 model
    calls total) and cache the texts plus the measured accuracy and
    field matches. Every OCR case reads from this cache."""
    global _OCR
    if _OCR is None:
        pages = []
        for image, gt_path, fields in (
                ("invoice_scan.png",
                 "scanned_invoice_ground_truth.txt", INVOICE_FIELDS),
                ("statement_scan.png",
                 "statement_ground_truth.txt", STATEMENT_FIELDS)):
            with open(os.path.join(FIXTURES, gt_path)) as fh:
                gt = fh.read()
            result = ocr_mod.ocr_image(os.path.join(FIXTURES, image))
            matched, missing = ocr_mod.fields_matched(
                fields, result["text"])
            pages.append({
                "image": image,
                "text": result["text"],
                "ground_truth": gt,
                "key_fields": fields,
                "word_accuracy": ocr_mod.word_accuracy(
                    gt, result["text"]),
                "fields_matched": matched,
                "fields_missing": missing,
                "seconds": result["seconds"],
            })
        _OCR = pages
    return _OCR


def _stub_ocr(pdf_path):
    with open(os.path.join(
            FIXTURES, "scanned_invoice_ground_truth.txt")) as fh:
        return [{"text": fh.read(), "seconds": 0.0}]


def _set_env(**pairs):
    old = {}
    for key, value in pairs.items():
        old[key] = os.environ.get(key)
        os.environ[key] = value
    return old


def _restore_env(old):
    for key, value in old.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value


def _full_counts():
    return {"csv_source": 12, "csv_target": 10, "csv_rejected": 2,
            "cobol_source": 8, "cobol_target": 8,
            "db2_source": 5, "db2_target": 5,
            "pdf_lines_source": 3, "pdf_lines_target": 3}


# ------------------------------------------------------------------
# D01-D11: v1 cases E1-E11 as executable checks
# ------------------------------------------------------------------

def d01_messy_csv_e1():
    result = _fixture_csv()
    check(result["columns"] == [
        "customer_id", "name", "email", "signup_date",
        "balance_gbp", "status"], "columns: %s" % result["columns"])
    check(result["dropped_columns"] == ["Balance (GBP)"],
          "dropped: %s" % result["dropped_columns"])
    check(len(result["records"]) == 10,
          "records: %d" % len(result["records"]))
    check(result["skipped_blank"] == 1,
          "skipped_blank: %d" % result["skipped_blank"])
    check(len(result["errors"]) == 2,
          "errors: %d" % len(result["errors"]))
    reasons = " ".join(e["reason"] for e in result["errors"])
    check("not-a-number" in reasons, "no non-numeric reason: %s" % reasons)
    check("duplicate customer_id CUS-004" in reasons,
          "no duplicate reason: %s" % reasons)
    by_id = {r["customer_id"]: r for r in result["records"]}
    check(by_id["CUS-001"]["balance_gbp"] == 1250.00, "CUS-001 balance")
    check(by_id["CUS-001"]["signup_date"] == "2021-03-15", "CUS-001 date")
    check(by_id["CUS-002"]["signup_date"] == "2021-04-15", "CUS-002 date")
    check(by_id["CUS-003"]["signup_date"] == "2021-05-20", "CUS-003 date")
    check(by_id["CUS-003"]["balance_gbp"] == 2300.75, "CUS-003 balance")
    check(by_id["CUS-005"]["status"] == "closed", "CUS-005 status")
    check(by_id["CUS-009"]["balance_gbp"] == 3410.10, "CUS-009 balance")


def d02_cobol_export_e2():
    parsed = _fixture_cobol()
    check(parsed["header"]["system"] == "LEGACY-CUST-SYS",
          "system: %s" % parsed["header"])
    check(parsed["header"]["export_date"] == "20211130",
          "export_date: %s" % parsed["header"])
    check(len(parsed["records"]) == 8,
          "records: %d" % len(parsed["records"]))
    check(parsed["trailer_count"] == 8, "trailer: %s" % parsed["trailer_count"])
    check(parsed["trailer_count"] == len(parsed["records"]),
          "trailer != detail count")
    first = parsed["records"][0]
    check(first["customer_id"] == "CUS-001", "first id")
    check(first["name"] == "Alice Merchant", "first name")
    check(first["balance_gbp"] == 1250.00, "first balance")
    check(first["status"] == "active", "first status")
    check(first["signup_date"] == "20210315", "first signup")


def d03_mock_connectors_e3():
    key_sets = []
    for cls, path in (
            (mainframe.MockVSAMConnector, "cobol_export.txt"),
            (mainframe.MockDB2Connector, "mainframe_customers.json")):
        conn = cls(os.path.join(FIXTURES, path))
        check(isinstance(conn, mainframe.MainframeConnector),
              "%s is not a MainframeConnector" % cls.__name__)
        check(conn.name.startswith("mock-"), "name: %s" % conn.name)
        info = conn.connect()
        check(info["mock"] is True, "connect did not say mock: %s" % info)
        rows = conn.query("customers")
        check(bool(rows), "%s returned no rows" % cls.__name__)
        check(all(isinstance(r, dict) for r in rows), "rows not dicts")
        key_sets.append(set(rows[0].keys()))
        try:
            conn.query("no_such_table")
            raise AssertionError("unknown table did not raise")
        except ValueError:
            pass
        conn.close()
    check(key_sets[0] == key_sets[1],
          "key sets differ: %s vs %s" % (key_sets[0], key_sets[1]))
    check(key_sets[0] == {"customer_id", "name", "balance_gbp",
                          "status", "signup_date"},
          "keys: %s" % key_sets[0])
    with open(os.path.join(PROJECT_ROOT, "README.md")) as fh:
        readme = fh.read()
    check("MOCK" in mainframe.MockVSAMConnector.__doc__,
          "VSAM docstring does not say MOCK")
    check("MOCK" in mainframe.MockDB2Connector.__doc__,
          "DB2 docstring does not say MOCK")
    check("mock" in readme.lower() and "No mainframe" in readme,
          "README does not state the connectors are mocks")


def d04_text_pdf_e4():
    path = os.path.join(FIXTURES, "invoice_text.pdf")
    invoice = pdfparse.parse_invoice(pdfparse.extract_text(path))
    check(invoice is not None, "invoice did not parse")
    check(invoice["invoice_number"] == "INV-2021-0847",
          "number: %s" % invoice["invoice_number"])
    check(invoice["invoice_date"] == "2021-11-18",
          "date: %s" % invoice["invoice_date"])
    check(invoice["customer"] == "CUS-002 Bob Carter",
          "customer: %s" % invoice["customer"])
    check(len(invoice["lines"]) == 3, "lines: %d" % len(invoice["lines"]))
    check(invoice["lines"][0]["description"] == "Widget A", "line 0 desc")
    check(invoice["lines"][0]["quantity"] == 4, "line 0 qty")
    check(invoice["lines"][0]["unit_price"] == 120.00, "line 0 unit")
    check(invoice["lines"][0]["amount"] == 480.00, "line 0 amount")
    check(invoice["lines"][1]["description"] == "Widget B", "line 1 desc")
    check(invoice["lines"][1]["amount"] == 420.00, "line 1 amount")
    check(invoice["lines"][2]["description"] == "Service fee", "line 2 desc")
    check(invoice["lines"][2]["amount"] == 347.50, "line 2 amount")
    check(invoice["total"] == 1247.50, "total: %s" % invoice["total"])
    check(abs(sum(l["amount"] for l in invoice["lines"])
              - invoice["total"]) < 0.005, "lines do not sum to total")


def d05_scanned_pdf_detection_e5():
    scanned = os.path.join(FIXTURES, "scanned_invoice.pdf")
    text = os.path.join(FIXTURES, "invoice_text.pdf")
    check(pdfparse.is_scanned(scanned) is True, "scanned not detected")
    check(pdfparse.is_scanned(text) is False, "text PDF flagged scanned")
    check(pdfparse.extract_text(scanned).strip() == "",
          "scanned PDF yielded text")
    check(pdfparse.parse_invoice("") is None, "empty text parsed")
    check(pdfparse.page_count(scanned) == 1, "scanned page count")
    check(pdfparse.page_count(text) == 1, "text page count")


def d06_ocr_accuracy_e6():
    pages = _ocr_pages()
    check(len(pages) == 2, "pages: %d" % len(pages))
    for page in pages:
        check(page["word_accuracy"] >= 0.90,
              "low accuracy on %s: %.4f"
              % (page["image"], page["word_accuracy"]))
        check(page["fields_missing"] == [],
              "missing fields on %s: %s"
              % (page["image"], page["fields_missing"]))
        check(len(page["fields_matched"]) == 6,
              "matched %d/6 on %s"
              % (len(page["fields_matched"]), page["image"]))
    mean = sum(p["word_accuracy"] for p in pages) / len(pages)
    check(mean >= 0.90, "mean accuracy %.4f" % mean)


def d07_sql_transforms_e7():
    csv_result = _fixture_csv()
    invoice = _fixture_invoice()
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "test.db")
        _load_raw(db_path, csv_result["records"], invoice)
        applied = run_transforms(db_path)
        check(applied == ["001_customers_typed.sql",
                          "002_invoices_typed.sql",
                          "003_customers_enriched.sql"],
              "applied: %s" % applied)
        check(run_transforms(db_path) == [], "second run was not a no-op")
        conn = sqlite3.connect(db_path)
        try:
            count = conn.execute(
                "SELECT COUNT(*) FROM customers").fetchone()[0]
            check(count == 10, "customers: %d" % count)
            total = conn.execute(
                "SELECT invoiced_total FROM customers_enriched "
                "WHERE customer_id = 'CUS-002'").fetchone()[0]
            check(abs(total - 1247.50) < 0.005,
                  "CUS-002 invoiced_total: %s" % total)
            lines = conn.execute(
                "SELECT COUNT(*) FROM invoice_lines").fetchone()[0]
            check(lines == 3, "invoice_lines: %d" % lines)
            applied_rows = conn.execute(
                "SELECT name FROM applied_transforms").fetchall()
            check(len(applied_rows) == 3, "applied rows: %s" % applied_rows)
        finally:
            conn.close()


def d08_vector_store_e8():
    csv_result = _fixture_csv()
    with tempfile.TemporaryDirectory() as tmp:
        store = ChunkedVectorStore(os.path.join(tmp, "store.db"))
        try:
            for r in csv_result["records"]:
                store.add_record("csv", r["customer_id"],
                                 record_text("csv", r))
            check(store.chunk_count() >= 10,
                  "chunks: %d" % store.chunk_count())
            hits = store.search("overdue balance")
            ids = {h["source_id"] for h in hits}
            check("CUS-004" in ids, "CUS-004 not in hits: %s" % ids)
            check(store.search("zzzznope") == [], "no-match search hit")
        finally:
            store.close()


def d09_reconciliation_e9():
    csv_result = _fixture_csv()
    cobol = _fixture_cobol()["records"]
    mismatches = reconcile.find_balance_mismatches(
        csv_result["records"], cobol)
    check(len(mismatches) == 1, "balance mismatches: %d" % len(mismatches))
    check(mismatches[0]["key"] == "CUS-004", "mismatch key")
    check(mismatches[0]["source"] == "cobol-vs-csv", "mismatch source")
    all_mismatches = (
        [{"source": "csv", "key": "row %d" % e["row"],
          "detail": e["reason"]} for e in csv_result["errors"]]
        + mismatches)
    check(len(all_mismatches) == 3, "total mismatches: %d" % len(all_mismatches))
    report = reconcile.build_report(_full_counts(), all_mismatches)
    check(report["balanced"] is True, "report not balanced")
    check(report["mismatch_count"] == 3, "mismatch_count")
    check(report["counts"]["csv_source"] == 12, "csv_source")
    check(report["counts"]["cobol_source"] == 8, "cobol_source")
    check(report["counts"]["db2_source"] == 5, "db2_source")
    check(report["counts"]["pdf_lines_source"] == 3, "pdf_lines_source")
    check(report["counts"]["csv_target"] == 10, "csv_target")
    check(report["counts"]["csv_rejected"] == 2, "csv_rejected")


def d10_dag_end_to_end_e10():
    old = _set_env(INGESTOR_OCR_STUB="1",
                   INGESTOR_FAIL_TRANSFORM_ONCE="1")
    try:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_dag(tmp, "demo-run")
            check(result.status == "completed",
                  "status: %s" % result.status)
            check(len(result.steps) == 7, "steps: %d" % len(result.steps))
            with open(os.path.join(tmp, "demo-run",
                                   "ledger.jsonl")) as fh:
                ledger = fh.read()
            check("step_retry" in ledger, "no step_retry in ledger")
            check("forced failure" in ledger, "no forced failure in ledger")
            check("transform" in ledger, "no transform in ledger")
            with open(os.path.join(tmp, "demo-run", "report",
                                   "reconciliation.json")) as fh:
                report = json.load(fh)
            check(report["mismatch_count"] == 3, "mismatch_count")
            check(report["balanced"] is True, "not balanced")
            resumed = Runner(build_workflow(), tmp).resume("demo-run")
            check(resumed.status == "completed",
                  "resume status: %s" % resumed.status)
            check(len(resumed.steps) == 7, "resume steps")
    finally:
        _restore_env(old)


def d11_full_pipeline_demo_e11():
    with tempfile.TemporaryDirectory() as tmp:
        report = run_pipeline(base_dir=PROJECT_ROOT, out_dir=tmp,
                              ocr_fn=_stub_ocr)
        check(report["counts"]["csv_source"] == 12, "csv_source")
        check(report["counts"]["csv_target"] == 10, "csv_target")
        check(report["counts"]["cobol_source"] == 8, "cobol_source")
        check(report["counts"]["db2_source"] == 5, "db2_source")
        check(report["counts"]["pdf_lines_source"] == 3, "pdf_lines_source")
        check(report["mismatch_count"] == 3, "mismatch_count")
        keys = {(m["source"], m["key"]) for m in report["mismatches"]}
        check(("cobol-vs-csv", "CUS-004") in keys, "no CUS-004 mismatch")
        check(report["balanced"] is True, "not balanced")
        check(report["trailer_count_matches"] is True, "trailer flag")
        check(report["scanned_pdf_routed_to_ocr"] is True, "ocr route flag")
        check(report["ocr_invoice_matches_text_pdf"] is True,
              "ocr invoice flag")
        check(report["chunks"] >= 10, "chunks: %s" % report["chunks"])
        check(os.path.exists(os.path.join(tmp, "reconciliation.md")),
              "no reconciliation.md")
        check(os.path.exists(os.path.join(tmp, "reconciliation.json")),
              "no reconciliation.json")
    check(os.path.exists(os.path.join(DEMO, "run_demo.py")),
          "demo/run_demo.py missing")
    for name in ("reconciliation.json", "reconciliation.md",
                 "ocr_report.json"):
        check(os.path.exists(os.path.join(EVIDENCE, name)),
              "demo evidence %s missing" % name)
    check(os.path.exists(os.path.join(DEMO, "evidence.txt")),
          "demo/evidence.txt missing")


# ------------------------------------------------------------------
# csvnorm: D12-D25
# ------------------------------------------------------------------

def d12_repair_header_units():
    cases = {
        " Customer Name ": "name",
        "CUST ID": "customer_id",
        "Cust_Id": "customer_id",
        "Balance (GBP)": "balance_gbp",
        "Balance": "balance_gbp",
        "EMAIL": "email",
        "signup DATE": "signup_date",
        "Status": "status",
        "Notes": "notes",
        "Sign-Up Date": "sign_up_date",
        "Customer--ID": "customer_id",
        "  BALANCE_GBP  ": "balance_gbp",
    }
    for raw, expected in cases.items():
        got = csvnorm.repair_header(raw)
        check(got == expected, "repair_header(%r) = %r, want %r"
              % (raw, got, expected))


def d13_repair_headers_duplicates():
    columns, dropped = csvnorm.repair_headers(
        ["Cust ID", "Customer Name", "Balance (GBP)", "Balance", "EMAIL"])
    check(columns == ["customer_id", "name", "balance_gbp", "email"],
          "columns: %s" % columns)
    check(dropped == ["Balance"], "dropped: %s" % dropped)
    columns, dropped = csvnorm.repair_headers(["A", "B", "A", "b"])
    check(columns == ["a", "b"], "columns: %s" % columns)
    check(dropped == ["A", "b"], "dropped: %s" % dropped)


def d14_coerce_date_formats():
    check(csvnorm.coerce_date("2021-03-15") == "2021-03-15", "iso")
    check(csvnorm.coerce_date("15/04/2021") == "2021-04-15", "dmy slashes")
    check(csvnorm.coerce_date("2021.05.20") == "2021-05-20", "dotted")
    check(csvnorm.coerce_date(" 2022-01-31 ") == "2022-01-31", "padded")
    for bad in ("04/15/2021", "2021/03/15", "31/02/2021",
                "not-a-date", ""):
        try:
            csvnorm.coerce_date(bad)
            raise AssertionError(
                "coerce_date(%r) did not raise" % bad)
        except ValueError:
            pass


def d15_coerce_float_variants():
    cases = {
        "GBP 1,250.00": 1250.00,
        "\u00a399.99": 99.99,
        "$1,000": 1000.00,
        "EUR 50.50": 50.50,
        " -45.00 ": -45.00,
        "0": 0.00,
        "0.00": 0.00,
        "3410.10": 3410.10,
    }
    for raw, expected in cases.items():
        got = csvnorm.coerce_float(raw)
        check(got == expected, "coerce_float(%r) = %r, want %r"
              % (raw, got, expected))
    for bad in ("(1,250.00)", "not-a-number", "", "GBP"):
        try:
            csvnorm.coerce_float(bad)
            raise AssertionError(
                "coerce_float(%r) did not raise" % bad)
        except ValueError:
            pass


def d16_coerce_value_per_column():
    check(csvnorm.coerce_value("status", "ACTIVE") == "active", "status")
    check(csvnorm.coerce_value("status", "Overdue") == "overdue", "status2")
    check(csvnorm.coerce_value("signup_date", "15/04/2021")
          == "2021-04-15", "date")
    check(csvnorm.coerce_value("balance_gbp", "\u00a310.00") == 10.00,
          "balance")
    check(csvnorm.coerce_value("name", "  Ann  ") == "Ann", "plain strip")
    check(csvnorm.coerce_value("notes", " x ") == "x", "unknown column")
    try:
        csvnorm.coerce_value("signup_date", "garbage")
        raise AssertionError("bad date did not raise")
    except ValueError:
        pass


def d17_synthetic_csv_synonyms():
    text = (
        " Customer ID , CUSTOMER NAME, Email , signup DATE,"
        " Balance (GBP), STATUS, Balance (GBP)\n"
        "CUS-101,Zoe Lane,zoe@example.com,2022-01-10,\"$2,500.00\","
        "Active,\"$2,500.00\"\n"
        "CUS-102,Yann Fox,yann@example.com,10/02/2022,75.25,ACTIVE,75.25\n"
        "CUS-103,Uma Ray,uma@example.com,2022.03.04,0.00,closed,0.00\n"
        "CUS-104,Vic Hall,vic@example.com,31/02/2022,10.00,active,10.00\n"
        "CUS-101,Zoe Lane,zoe@example.com,2022-01-10,2500.00,active,2500.00\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(_write_csv(tmp, text))
    check(result["columns"] == ["customer_id", "name", "email",
                                "signup_date", "balance_gbp", "status"],
          "columns: %s" % result["columns"])
    check(result["dropped_columns"] == [" Balance (GBP)"],
          "dropped: %s" % result["dropped_columns"])
    check(len(result["records"]) == 3, "records: %d" % len(result["records"]))
    check(len(result["errors"]) == 2, "errors: %d" % len(result["errors"]))
    by_id = {r["customer_id"]: r for r in result["records"]}
    check(by_id["CUS-101"]["balance_gbp"] == 2500.00, "CUS-101 balance")
    check(by_id["CUS-102"]["signup_date"] == "2022-02-10", "CUS-102 date")
    check(by_id["CUS-103"]["signup_date"] == "2022-03-04", "CUS-103 date")
    check(by_id["CUS-103"]["status"] == "closed", "CUS-103 status")
    reasons = " ".join(e["reason"] for e in result["errors"])
    check("unparseable date" in reasons, "no bad-date reason: %s" % reasons)
    check("duplicate customer_id CUS-101" in reasons,
          "no duplicate reason: %s" % reasons)


def d18_blank_rows_skipped():
    text = (
        "customer_id,name,balance_gbp\n"
        "CUS-1,Ann,10.00\n"
        "\n"
        "CUS-2,Bob,20.00\n"
        ",,\n"
        "   ,   ,   \n"
        "CUS-3,Cat,30.00\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(_write_csv(tmp, text))
    check(result["skipped_blank"] == 3,
          "skipped_blank: %d" % result["skipped_blank"])
    check(len(result["records"]) == 3, "records: %d" % len(result["records"]))
    check(result["errors"] == [], "errors: %s" % result["errors"])


def d19_bad_date_rows_rejected():
    text = (
        "customer_id,name,signup_date,balance_gbp\n"
        "CUS-1,Ann,2022-01-10,10.00\n"
        "CUS-2,Bob,31/02/2022,20.00\n"
        "CUS-3,Cat,04/15/2022,30.00\n"
        "CUS-4,Dan,2022-02-01,40.00\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(_write_csv(tmp, text))
    check(len(result["records"]) == 2, "records: %d" % len(result["records"]))
    check(len(result["errors"]) == 2, "errors: %d" % len(result["errors"]))
    check([e["row"] for e in result["errors"]] == [3, 4],
          "error rows: %s" % result["errors"])
    for err in result["errors"]:
        check("unparseable date" in err["reason"],
              "reason: %s" % err["reason"])
    ids = {r["customer_id"] for r in result["records"]}
    check(ids == {"CUS-1", "CUS-4"}, "kept ids: %s" % ids)


def d20_duplicate_id_repeated():
    text = (
        "customer_id,name,balance_gbp\n"
        "CUS-1,Ann,10.00\n"
        "CUS-2,Bob,20.00\n"
        "CUS-1,Ann,10.00\n"
        "CUS-1,Ann,10.00\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(_write_csv(tmp, text))
    check(len(result["records"]) == 2, "records: %d" % len(result["records"]))
    check(len(result["errors"]) == 2, "errors: %d" % len(result["errors"]))
    check([e["row"] for e in result["errors"]] == [4, 5],
          "error rows: %s" % result["errors"])
    for err in result["errors"]:
        check(err["reason"] == "duplicate customer_id CUS-1",
              "reason: %s" % err["reason"])


def d21_short_and_extra_cells():
    text = (
        "customer_id,name,balance_gbp\n"
        "CUS-1,Ann,10.00,EXTRA\n"
        "CUS-2,Bob\n"
        "CUS-1,Ann,10.00\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(_write_csv(tmp, text))
    check(len(result["records"]) == 1, "records: %d" % len(result["records"]))
    check(result["records"][0]["customer_id"] == "CUS-1", "kept row")
    check(len(result["errors"]) == 2, "errors: %d" % len(result["errors"]))
    check([e["row"] for e in result["errors"]] == [3, 4],
          "error rows: %s" % result["errors"])
    check("could not convert string to float" in result["errors"][0]["reason"],
          "short-row reason: %s" % result["errors"][0]["reason"])
    check("duplicate customer_id CUS-1" in result["errors"][1]["reason"],
          "dup reason: %s" % result["errors"][1]["reason"])


def d22_id_column_options():
    text = (
        "customer_id,name,balance_gbp\n"
        "CUS-1,Ann,10.00\n"
        "CUS-1,Ann,10.00\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        path = _write_csv(tmp, text)
        no_check = csvnorm.normalise_csv(path, id_column=None)
        check(len(no_check["records"]) == 2,
              "id_column=None kept %d" % len(no_check["records"]))
        check(no_check["errors"] == [], "id_column=None errors")
        by_name = csvnorm.normalise_csv(path, id_column="name")
        check(len(by_name["records"]) == 1, "id_column=name records")
        check(len(by_name["errors"]) == 1, "id_column=name errors")
        check("duplicate name Ann" in by_name["errors"][0]["reason"],
              "reason: %s" % by_name["errors"][0]["reason"])


def d23_empty_and_header_only_csv():
    with tempfile.TemporaryDirectory() as tmp:
        empty = csvnorm.normalise_csv(_write_csv(tmp, ""))
        check(empty == {"columns": [], "dropped_columns": [],
                        "records": [], "errors": [], "skipped_blank": 0},
              "empty: %s" % empty)
        header_only = csvnorm.normalise_csv(_write_csv(tmp, "a,b\n"))
        check(header_only["columns"] == ["a", "b"], "header-only columns")
        check(header_only["records"] == [], "header-only records")
        check(header_only["errors"] == [], "header-only errors")
        check(header_only["skipped_blank"] == 0, "header-only skipped")


def d24_fixture_csv_spot_values():
    result = _fixture_csv()
    by_id = {r["customer_id"]: r for r in result["records"]}
    check(by_id["CUS-006"]["balance_gbp"] == 1099.99, "CUS-006 balance")
    check(by_id["CUS-006"]["signup_date"] == "2021-08-12", "CUS-006 date")
    check(by_id["CUS-008"]["signup_date"] == "2021-10-10", "CUS-008 date")
    check(by_id["CUS-008"]["balance_gbp"] == 640.00, "CUS-008 balance")
    check(by_id["CUS-010"]["balance_gbp"] == 920.00, "CUS-010 balance")
    check(by_id["CUS-002"]["status"] == "active",
          "CUS-002 status not lowered")
    check(by_id["CUS-003"]["status"] == "active",
          "CUS-003 status not lowered")
    check(by_id["CUS-004"]["status"] == "overdue", "CUS-004 status")
    check(by_id["CUS-007"]["balance_gbp"] == 75.25, "CUS-007 balance")
    check(all(isinstance(r["balance_gbp"], float)
              for r in result["records"]), "balance not float")
    check(all(len(r["signup_date"]) == 10
              and r["signup_date"][4] == "-"
              for r in result["records"]), "date not ISO")


def d25_fixture_csv_error_detail():
    result = _fixture_csv()
    check([e["row"] for e in result["errors"]] == [12, 13],
          "error rows: %s" % result["errors"])
    check(result["errors"][0]["reason"]
          == "could not convert string to float: 'not-a-number'",
          "reason 0: %s" % result["errors"][0]["reason"])
    check(result["errors"][1]["reason"]
          == "duplicate customer_id CUS-004",
          "reason 1: %s" % result["errors"][1]["reason"])
    check(result["errors"][0]["raw"][0] == "CUS-011",
          "raw row 0: %s" % result["errors"][0]["raw"])
    check(result["errors"][1]["raw"][0] == "CUS-004",
          "raw row 1: %s" % result["errors"][1]["raw"])
    check("not-a-number" in result["errors"][0]["raw"],
          "raw row missing bad value")


# ------------------------------------------------------------------
# mainframe / COBOL: D26-D33
# ------------------------------------------------------------------

def d26_cobol_all_records():
    parsed = _fixture_cobol()
    by_id = {r["customer_id"]: r for r in parsed["records"]}
    check(by_id["CUS-004"]["balance_gbp"] == 421.00, "CUS-004 balance")
    check(by_id["CUS-004"]["status"] == "overdue", "CUS-004 status")
    check(by_id["CUS-004"]["signup_date"] == "20210601", "CUS-004 signup")
    check(by_id["CUS-008"]["name"] == "Henry Marsh", "CUS-008 name")
    check(by_id["CUS-008"]["balance_gbp"] == 640.00, "CUS-008 balance")
    check(by_id["CUS-005"]["balance_gbp"] == 0.00, "CUS-005 zero balance")
    check(by_id["CUS-005"]["status"] == "closed", "CUS-005 status")
    check(by_id["CUS-002"]["balance_gbp"] == 845.50, "CUS-002 balance")
    check(by_id["CUS-007"]["balance_gbp"] == 75.25, "CUS-007 balance")
    check(all(set(r.keys()) == {"customer_id", "name", "balance_gbp",
                                "status", "signup_date"}
              for r in parsed["records"]), "record keys")


def d27_cobol_header_trailer():
    parsed = _fixture_cobol()
    check(parsed["header"] == {"system": "LEGACY-CUST-SYS",
                               "export_date": "20211130"},
          "header: %s" % parsed["header"])
    check(parsed["trailer_count"] == 8, "trailer")
    check(parsed["trailer_count"] == len(parsed["records"]),
          "trailer != count")


def d28_vsam_connector_cycle():
    conn = mainframe.MockVSAMConnector(
        os.path.join(FIXTURES, "cobol_export.txt"))
    try:
        conn.query("customers")
        raise AssertionError("query before connect did not raise")
    except RuntimeError:
        pass
    info = conn.connect()
    check(info == {"system": "LEGACY-CUST-SYS", "mock": True},
          "connect info: %s" % info)
    rows = conn.query("customers")
    check(len(rows) == 8, "rows: %d" % len(rows))
    check(conn.trailer_count() == 8, "trailer_count()")
    rows[0]["balance_gbp"] = -1.0
    check(conn.query("customers")[0]["balance_gbp"] == 1250.00,
          "query did not return copies")
    try:
        conn.query("invoices")
        raise AssertionError("unknown table did not raise")
    except ValueError:
        pass
    conn.close()
    try:
        conn.query("customers")
        raise AssertionError("query after close did not raise")
    except RuntimeError:
        pass
    try:
        conn.trailer_count()
        raise AssertionError("trailer_count after close did not raise")
    except RuntimeError:
        pass


def d29_db2_connector_cycle():
    conn = mainframe.MockDB2Connector(
        os.path.join(FIXTURES, "mainframe_customers.json"))
    try:
        conn.query("customers")
        raise AssertionError("query before connect did not raise")
    except RuntimeError:
        pass
    info = conn.connect()
    check(info == {"rows": 5, "mock": True}, "connect info: %s" % info)
    rows = conn.query("customers")
    check(len(rows) == 5, "rows: %d" % len(rows))
    rows[0]["name"] = "CHANGED"
    check(conn.query("customers")[0]["name"] == "Alice Merchant",
          "query did not return copies")
    try:
        conn.query("invoices")
        raise AssertionError("unknown table did not raise")
    except ValueError:
        pass
    conn.close()
    try:
        conn.query("customers")
        raise AssertionError("query after close did not raise")
    except RuntimeError:
        pass


def d30_connector_interface():
    for cls in (mainframe.MockVSAMConnector, mainframe.MockDB2Connector):
        check(issubclass(cls, mainframe.MainframeConnector),
              "%s not a subclass" % cls.__name__)
    base = mainframe.MainframeConnector()
    check(base.name == "base", "base name")
    for method in ("connect", "query", "close"):
        try:
            getattr(base, method)("customers") if method == "query" \
                else getattr(base, method)()
            raise AssertionError("base %s did not raise" % method)
        except NotImplementedError:
            pass
    check(mainframe.MockVSAMConnector.name == "mock-vsam", "vsam name")
    check(mainframe.MockDB2Connector.name == "mock-db2", "db2 name")


def d31_mock_honesty_and_fixture_dir():
    check("MOCK" in mainframe.__doc__, "module docstring hides the mock")
    check("no mainframe to connect to" in mainframe.__doc__.lower(),
          "module docstring lacks the no-mainframe line")
    check("No live mainframe" in mainframe.MockVSAMConnector.__doc__,
          "VSAM docstring lacks the no-live-mainframe line")
    check("No live mainframe" in mainframe.MockDB2Connector.__doc__,
          "DB2 docstring lacks the no-live-mainframe line")
    check(mainframe.fixture_dir().endswith("fixtures"),
          "fixture_dir: %s" % mainframe.fixture_dir())
    check(os.path.isdir(mainframe.fixture_dir()), "fixture_dir not a dir")
    with open(os.path.join(PROJECT_ROOT, "README.md")) as fh:
        readme = fh.read()
    check("MOCKS" in readme or "mock" in readme.lower(), "README mock")
    check("no live mainframe" in readme.lower(), "README live-mainframe")


def d32_db2_fixture_content():
    rows = _fixture_db2()
    by_id = {r["customer_id"]: r for r in rows}
    check(set(by_id) == {"CUS-001", "CUS-003", "CUS-005", "CUS-007",
                         "CUS-009"}, "db2 ids: %s" % sorted(by_id))
    check(by_id["CUS-003"]["balance_gbp"] == 2300.75, "CUS-003 balance")
    check(by_id["CUS-009"]["status"] == "overdue", "CUS-009 status")
    check(by_id["CUS-009"]["balance_gbp"] == 3410.10, "CUS-009 balance")
    check(by_id["CUS-005"]["balance_gbp"] == 0.00, "CUS-005 balance")
    check(by_id["CUS-005"]["status"] == "closed", "CUS-005 status")
    check(by_id["CUS-007"]["signup_date"] == "2021-09-30", "CUS-007 date")


def d33_cobol_vs_csv_balances():
    csv_by_id = {r["customer_id"]: r
                 for r in _fixture_csv()["records"]}
    cobol = _fixture_cobol()["records"]
    differing = []
    for row in cobol:
        cid = row["customer_id"]
        check(cid in csv_by_id, "COBOL id %s missing from CSV" % cid)
        if abs(csv_by_id[cid]["balance_gbp"]
               - row["balance_gbp"]) > 0.005:
            differing.append(cid)
    check(differing == ["CUS-004"], "differing: %s" % differing)


# ------------------------------------------------------------------
# pdfparse: D34-D39
# ------------------------------------------------------------------

def d34_text_pdf_extraction():
    path = os.path.join(FIXTURES, "invoice_text.pdf")
    text = pdfparse.extract_text(path)
    check("INVOICE INV-2021-0847" in text, "no invoice header in text")
    check("Widget A" in text, "no Widget A in text")
    check("Total: 1247.50" in text, "no total in text")
    check("CUS-002 Bob Carter" in text, "no customer in text")
    check(pdfparse.page_count(path) == 1, "page count")
    check(len(text.split()) >= 5, "too few words")


def d35_invoice_line_details():
    invoice = _fixture_invoice()
    check(invoice["lines"][1]["quantity"] == 2, "line 1 qty")
    check(invoice["lines"][1]["unit_price"] == 210.00, "line 1 unit")
    check(invoice["lines"][2]["quantity"] == 1, "line 2 qty")
    check(invoice["lines"][2]["unit_price"] == 347.50, "line 2 unit")
    total = sum(l["amount"] for l in invoice["lines"])
    check(abs(total - 1247.50) < 0.005, "line sum %.2f" % total)
    check(all(l["quantity"] * l["unit_price"] == l["amount"]
              for l in invoice["lines"]),
          "qty * unit != amount on some line")


def d36_parse_invoice_rejects():
    check(pdfparse.parse_invoice("hello world, no invoice here") is None,
          "garbage parsed")
    check(pdfparse.parse_invoice(
        "INVOICE INV-1\nTotal: 5.00\n") is not None,
          "number+total without lines rejected")
    check(pdfparse.parse_invoice("Total: 5.00\nWidget A") is None,
          "missing number parsed")
    check(pdfparse.parse_invoice("INVOICE INV-1\nWidget A") is None,
          "missing total parsed")
    check(pdfparse.parse_invoice("") is None, "empty parsed")


def d37_scanned_thresholds():
    text_pdf = os.path.join(FIXTURES, "invoice_text.pdf")
    scanned_pdf = os.path.join(FIXTURES, "scanned_invoice.pdf")
    check(pdfparse.is_scanned(text_pdf, min_words=5) is False,
          "text pdf min_words=5")
    check(pdfparse.is_scanned(text_pdf, min_words=1000) is True,
          "text pdf min_words=1000 should be scanned by threshold")
    check(pdfparse.is_scanned(scanned_pdf, min_words=1) is True,
          "scanned min_words=1")
    check(pdfparse.is_scanned(scanned_pdf, min_words=5) is True,
          "scanned min_words=5")
    words = len(pdfparse.extract_text(text_pdf).split())
    check(words >= 5, "text pdf has %d words" % words)
    check(len(pdfparse.extract_text(scanned_pdf).split()) == 0,
          "scanned pdf has words")


def d38_missing_pdf():
    check(pdfparse.extract_text("/tmp/definitely-not-a-file.pdf") == "",
          "missing file yielded text")
    check(pdfparse.page_count("/tmp/definitely-not-a-file.pdf") == 0,
          "missing file page count")
    check(pdfparse.is_scanned("/tmp/definitely-not-a-file.pdf") is True,
          "missing file not scanned")


def d39_ground_truth_text_parses():
    with open(os.path.join(
            FIXTURES, "scanned_invoice_ground_truth.txt")) as fh:
        gt_text = fh.read()
    invoice = pdfparse.parse_invoice(gt_text)
    check(invoice is not None, "ground truth did not parse")
    check(invoice["invoice_number"] == "INV-2021-0847", "number")
    check(invoice["invoice_date"] == "2021-11-18", "date")
    check(invoice["total"] == 1247.50, "total")
    check(len(invoice["lines"]) == 3, "lines")
    check(invoice == _fixture_invoice(),
          "ground-truth parse differs from text-PDF parse")


# ------------------------------------------------------------------
# OCR: D40-D42 (D06 is E6; all share the 2-call cache)
# ------------------------------------------------------------------

def d40_ocr_text_parses_to_invoice():
    pages = _ocr_pages()
    invoice_text = pages[0]["text"]
    invoice = pdfparse.parse_invoice(invoice_text)
    check(invoice is not None, "OCR text did not parse as an invoice")
    text_invoice = _fixture_invoice()
    check(invoice["invoice_number"]
          == text_invoice["invoice_number"], "OCR invoice number")
    check(abs(invoice["total"] - text_invoice["total"]) < 0.005,
          "OCR total %.2f vs %.2f"
          % (invoice["total"], text_invoice["total"]))
    check(invoice["invoice_date"] == text_invoice["invoice_date"],
          "OCR invoice date")
    check(len(invoice["lines"]) == 3, "OCR lines: %d" % len(invoice["lines"]))


def d41_ocr_pdf_renders_pages():
    calls = []
    real_ocr_image = ocr_mod.ocr_image

    def stub(image_path, **kwargs):
        calls.append(image_path)
        return {"text": "STUB PAGE TEXT", "seconds": 0.1,
                "model": "stub"}

    ocr_mod.ocr_image = stub
    try:
        results = ocr_mod.ocr_pdf(
            os.path.join(FIXTURES, "scanned_invoice.pdf"))
    finally:
        ocr_mod.ocr_image = real_ocr_image
    check(len(results) == 1, "pages rendered: %d" % len(results))
    check(results[0]["text"] == "STUB PAGE TEXT", "page text")
    check(results[0]["page"].endswith(".png"),
          "page name: %s" % results[0]["page"])
    check(len(calls) == 1, "model stub calls: %d" % len(calls))
    check(calls[0].endswith(".png"), "stub got non-png: %s" % calls[0])


def d42_ocr_pure_helpers():
    check(ocr_mod.word_accuracy("", "") == 1.0, "empty/empty")
    check(ocr_mod.word_accuracy("a b", "") == 0.0, "expected/empty")
    check(ocr_mod.word_accuracy("hello world", "hello world") == 1.0,
          "identical")
    check(ocr_mod.word_accuracy("Hello, World!", "hello world") == 1.0,
          "case/punct forgiving")
    acc = ocr_mod.word_accuracy("total 1247.50", "total 1247.51")
    check(acc < 1.0, "digit change not penalised: %.4f" % acc)
    matched, missing = ocr_mod.fields_matched(
        ["INV-2021-0847", "1247.50", "absent-field"],
        "Invoice inv 2021 0847 total 1247.50")
    check(matched == ["INV-2021-0847", "1247.50"],
          "matched: %s" % matched)
    check(missing == ["absent-field"], "missing: %s" % missing)
    check(ocr_mod.fields_matched([], "anything") == ([], []),
          "empty fields")
    import base64
    raw = base64.b64decode(ocr_mod._image_b64(
        os.path.join(FIXTURES, "invoice_scan.png")))
    check(raw[:8] == b"\x89PNG\r\n\x1a\n", "b64 is not a PNG")
    check(ocr_mod.DEFAULT_MODEL
          == "muse-glimmer:30b-q4_K_M-dflash", "default model")
    check("Transcribe all text" in ocr_mod.PROMPT, "prompt")


# ------------------------------------------------------------------
# transforms: D43-D48
# ------------------------------------------------------------------

def _fresh_db(tmp, records=None, invoice="default"):
    csv_result = _fixture_csv()
    if records is None:
        records = csv_result["records"]
    if invoice == "default":
        invoice = _fixture_invoice()
    db_path = os.path.join(tmp, "t.db")
    _load_raw(db_path, records, invoice)
    return db_path


def d43_manifest_order_and_applied_table():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = _fresh_db(tmp)
        applied = run_transforms(db_path)
        check(applied == ["001_customers_typed.sql",
                          "002_invoices_typed.sql",
                          "003_customers_enriched.sql"],
              "applied: %s" % applied)
        conn = sqlite3.connect(db_path)
        try:
            rows = conn.execute(
                "SELECT name, applied_at FROM applied_transforms "
                "ORDER BY rowid").fetchall()
            check([r[0] for r in rows] == applied,
                  "applied rows: %s" % rows)
            check(all(r[1] for r in rows), "applied_at empty")
            with open(os.path.join(
                    PROJECT_ROOT, "ingestor", "transforms",
                    "manifest.json")) as fh:
                manifest = json.load(fh)
            check(manifest["transforms"] == applied, "manifest mismatch")
        finally:
            conn.close()


def d44_customers_table_typed():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = _fresh_db(tmp)
        run_transforms(db_path)
        conn = sqlite3.connect(db_path)
        try:
            row = conn.execute(
                "SELECT customer_id, name, email, signup_date, "
                "balance_gbp, status, typeof(balance_gbp) FROM customers "
                "WHERE customer_id = 'CUS-001'").fetchone()
            check(row == ("CUS-001", "Alice Merchant",
                          "alice@example.com", "2021-03-15", 1250.00,
                          "active", "real"), "CUS-001 row: %s" % (row,))
            count = conn.execute(
                "SELECT COUNT(*) FROM customers").fetchone()[0]
            check(count == 10, "customers: %d" % count)
            closed = conn.execute(
                "SELECT COUNT(*) FROM customers WHERE status='closed'"
                ).fetchone()[0]
            check(closed == 1, "closed: %d" % closed)
            overdue = conn.execute(
                "SELECT customer_id FROM customers WHERE status='overdue' "
                "ORDER BY customer_id").fetchall()
            check(overdue == [("CUS-004",), ("CUS-009",)],
                  "overdue: %s" % overdue)
        finally:
            conn.close()


def d45_invoices_and_lines():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = _fresh_db(tmp)
        run_transforms(db_path)
        conn = sqlite3.connect(db_path)
        try:
            inv = conn.execute(
                "SELECT invoice_number, invoice_date, customer, total "
                "FROM invoices").fetchall()
            check(inv == [("INV-2021-0847", "2021-11-18",
                           "CUS-002 Bob Carter", 1247.50)],
                  "invoices: %s" % inv)
            lines = conn.execute(
                "SELECT description, quantity, unit_price, amount "
                "FROM invoice_lines ORDER BY rowid").fetchall()
            check(lines == [("Widget A", 4, 120.00, 480.00),
                            ("Widget B", 2, 210.00, 420.00),
                            ("Service fee", 1, 347.50, 347.50)],
                  "lines: %s" % lines)
        finally:
            conn.close()


def d46_customers_enriched_totals():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = _fresh_db(tmp)
        run_transforms(db_path)
        conn = sqlite3.connect(db_path)
        try:
            count = conn.execute(
                "SELECT COUNT(*) FROM customers_enriched").fetchone()[0]
            check(count == 10, "enriched: %d" % count)
            total = conn.execute(
                "SELECT invoiced_total FROM customers_enriched "
                "WHERE customer_id = 'CUS-002'").fetchone()[0]
            check(abs(total - 1247.50) < 0.005, "CUS-002 total: %s" % total)
            zero = conn.execute(
                "SELECT COUNT(*) FROM customers_enriched "
                "WHERE invoiced_total = 0.0").fetchone()[0]
            check(zero == 9, "zero-total customers: %d" % zero)
            check(conn.execute(
                "SELECT invoiced_total FROM customers_enriched "
                "WHERE customer_id = 'CUS-001'").fetchone()[0] == 0.0,
                "CUS-001 total")
        finally:
            conn.close()


def d47_rerun_after_clearing_applied_guard():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = _fresh_db(tmp)
        run_transforms(db_path)
        conn = sqlite3.connect(db_path)
        conn.execute("DELETE FROM applied_transforms")
        conn.commit()
        conn.close()
        applied = run_transforms(db_path)
        check(applied == ["001_customers_typed.sql",
                          "002_invoices_typed.sql",
                          "003_customers_enriched.sql"],
              "re-applied: %s" % applied)
        conn = sqlite3.connect(db_path)
        try:
            check(conn.execute(
                "SELECT COUNT(*) FROM invoice_lines").fetchone()[0] == 3,
                "lines duplicated on re-run")
            check(conn.execute(
                "SELECT COUNT(*) FROM customers").fetchone()[0] == 10,
                "customers duplicated on re-run")
            check(conn.execute(
                "SELECT COUNT(*) FROM invoices").fetchone()[0] == 1,
                "invoices duplicated on re-run")
        finally:
            conn.close()


def d48_transforms_empty_raw_load():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "e.db")
        _load_raw(db_path, [], None)
        applied = run_transforms(db_path)
        check(len(applied) == 3, "applied: %s" % applied)
        conn = sqlite3.connect(db_path)
        try:
            for table in ("customers", "invoices", "invoice_lines",
                          "customers_enriched"):
                count = conn.execute(
                    "SELECT COUNT(*) FROM %s" % table).fetchone()[0]
                check(count == 0, "%s: %d" % (table, count))
        finally:
            conn.close()


# ------------------------------------------------------------------
# vectorstore: D49-D55
# ------------------------------------------------------------------

def d49_chunk_text_units():
    check(chunk_text("short text") == ["short text"], "short")
    check(chunk_text("") == [], "empty")
    check(chunk_text("   ") == [], "whitespace only")
    check(chunk_text("a\n\t b  c") == ["a b c"], "whitespace collapse")
    check(len(chunk_text("x" * 400)) == 1, "exact 400")
    chunks = chunk_text("x" * 401)
    check(len(chunks) == 2, "401 chars: %d" % len(chunks))
    check(len(chunks[0]) == 400 and len(chunks[1]) == 51,
          "401 split: %s" % [len(c) for c in chunks])
    long_chunks = chunk_text("word " * 200)
    check(len(long_chunks) == 3, "200 words: %d" % len(long_chunks))
    check(long_chunks[1][:50] == long_chunks[0][-50:],
          "overlap is not 50 chars")
    check(all(len(c) <= 400 for c in long_chunks), "chunk over size")


def d50_add_record_chunk_indexes():
    with tempfile.TemporaryDirectory() as tmp:
        store = ChunkedVectorStore(os.path.join(tmp, "s.db"))
        try:
            n = store.add_record("csv", "CUS-001",
                                 "word " * 200)
            check(n == 3, "add_record returned %d" % n)
            check(store.chunk_count() == 3, "chunk_count")
            conn = sqlite3.connect(os.path.join(tmp, "s.db"))
            try:
                rows = conn.execute(
                    "SELECT source, source_id, chunk_index FROM chunks "
                    "ORDER BY chunk_index").fetchall()
                check(rows == [("csv", "CUS-001", 0),
                               ("csv", "CUS-001", 1),
                               ("csv", "CUS-001", 2)],
                      "stored rows: %s" % rows)
                check(conn.execute(
                    "SELECT COUNT(*) FROM chunks WHERE embedding "
                    "IS NOT NULL").fetchone()[0] == 0,
                    "embedding stored without embed=True")
            finally:
                conn.close()
            n2 = store.add_record("csv", "CUS-002", "tiny")
            check(n2 == 1, "short record chunks: %d" % n2)
            check(store.chunk_count() == 4, "total chunks")
        finally:
            store.close()


def d51_search_semantics():
    csv_result = _fixture_csv()
    with tempfile.TemporaryDirectory() as tmp:
        store = ChunkedVectorStore(os.path.join(tmp, "s.db"))
        try:
            for r in csv_result["records"]:
                store.add_record("csv", r["customer_id"],
                                 record_text("csv", r))
            hits = store.search("grace liu")
            check(len(hits) == 1, "grace liu hits: %d" % len(hits))
            check(hits[0]["source_id"] == "CUS-007", "grace liu id")
            check(all(set(h.keys()) == {"source", "source_id",
                                        "chunk_index", "text"}
                      for h in hits), "hit keys")
            check(store.search("GRACE LIU")[0]["source_id"] == "CUS-007",
                  "case-insensitive search")
            check(store.search("grace overdue") == [],
                  "AND semantics broken")
            check(len(store.search("balance gbp", limit=1)) == 1,
                  "limit ignored")
            check(store.search("") == [], "empty query hit")
            check(store.search("   ") == [], "blank query hit")
        finally:
            store.close()


def d52_record_text_shapes():
    invoice = {"invoice_number": "INV-9", "invoice_date": "2022-01-05",
               "lines": [{"description": "Gadget X", "quantity": 3,
                          "amount": 75.00},
                         {"description": "Gadget Y", "quantity": 10,
                          "amount": 25.00}],
               "total": 100.00}
    text = record_text("invoice", invoice)
    check("Invoice INV-9 dated 2022-01-05" in text, "invoice header: %s"
          % text)
    check("Gadget X quantity 3 amount 75.00" in text, "invoice line")
    check("Total 100.00" in text, "invoice total")
    cust = {"customer_id": "CUS-001", "name": "Ann", "email": "a@b.c",
            "signup_date": "2021-01-01", "balance_gbp": 5.0,
            "status": "active"}
    ctext = record_text("csv", cust)
    check("customer id CUS-001" in ctext, "customer id: %s" % ctext)
    check("balance gbp 5.0" in ctext, "balance: %s" % ctext)
    check("status active" in ctext, "status: %s" % ctext)
    sparse = record_text("csv", {"customer_id": "CUS-9", "name": "Zed"})
    check(sparse == "customer id CUS-9. name Zed",
          "sparse record: %r" % sparse)


def d53_all_feeds_chunk_count_and_search():
    csv_result = _fixture_csv()
    cobol = _fixture_cobol()["records"]
    db2_rows = _fixture_db2()
    invoice = _fixture_invoice()
    with tempfile.TemporaryDirectory() as tmp:
        store = ChunkedVectorStore(os.path.join(tmp, "s.db"))
        try:
            for r in csv_result["records"]:
                store.add_record("csv", r["customer_id"],
                                 record_text("csv", r))
            for r in cobol:
                store.add_record("cobol", r["customer_id"],
                                 record_text("cobol", r))
            for r in db2_rows:
                store.add_record("db2", r["customer_id"],
                                 record_text("db2", r))
            store.add_record("invoice", invoice["invoice_number"],
                             record_text("invoice", invoice))
            check(store.chunk_count() == 24,
                  "chunks: %d" % store.chunk_count())
            hits = store.search("overdue balance")
            ids = {(h["source"], h["source_id"]) for h in hits}
            check(("csv", "CUS-004") in ids, "CUS-004 csv missing")
            check(store.search("zzzznope") == [], "no-match hit")
            inv_hits = store.search("widget a")
            check(any(h["source_id"] == "INV-2021-0847"
                      for h in inv_hits), "invoice not searchable")
        finally:
            store.close()


def d54_search_by_id_and_name():
    csv_result = _fixture_csv()
    cobol = _fixture_cobol()["records"]
    with tempfile.TemporaryDirectory() as tmp:
        store = ChunkedVectorStore(os.path.join(tmp, "s.db"))
        try:
            for r in csv_result["records"]:
                store.add_record("csv", r["customer_id"],
                                 record_text("csv", r))
            for r in cobol:
                store.add_record("cobol", r["customer_id"],
                                 record_text("cobol", r))
            hits = store.search("CUS-004")
            check({(h["source"], h["source_id"]) for h in hits}
                  == {("csv", "CUS-004"), ("cobol", "CUS-004")},
                  "CUS-004 hits: %s" % hits)
            grace = store.search("grace liu")
            check(len(grace) == 2, "grace hits: %d" % len(grace))
            check({h["source"] for h in grace} == {"csv", "cobol"},
                  "grace sources")
            check(store.search("henry marsh")[0]["source_id"] == "CUS-008",
                  "henry marsh")
        finally:
            store.close()


def d55_embedding_leg_degrades():
    check(try_embed("hello", ollama_url="http://127.0.0.1:1",
                    timeout=5) is None,
          "unreachable embed did not return None")
    vec = try_embed("hello world")
    check(isinstance(vec, list) and len(vec) == 1024,
          "live embed: %s" % (len(vec) if isinstance(vec, list) else vec))
    check(all(isinstance(v, float) for v in vec), "embed not floats")
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "s.db")
        store = ChunkedVectorStore(db_path)
        try:
            n = store.add_record("csv", "CUS-001", "short text",
                                 embed=True)
            check(n == 1, "embed add_record: %d" % n)
        finally:
            store.close()
        conn = sqlite3.connect(db_path)
        try:
            row = conn.execute(
                "SELECT embedding FROM chunks").fetchone()
            check(row[0] is not None, "embedding not stored")
            stored = json.loads(row[0])
            check(isinstance(stored, list) and len(stored) == 1024,
                  "stored embedding len: %d" % len(stored))
        finally:
            conn.close()


# ------------------------------------------------------------------
# reconcile: D56-D60
# ------------------------------------------------------------------

def d56_build_report_balanced():
    mismatches = [{"source": "csv", "key": "row 12",
                   "detail": "could not convert string to float: "
                             "'not-a-number'"},
                  {"source": "csv", "key": "row 13",
                   "detail": "duplicate customer_id CUS-004"},
                  {"source": "cobol-vs-csv", "key": "CUS-004",
                   "detail": "balance differs: CSV 412.00 vs COBOL 421.00"}]
    report = reconcile.build_report(_full_counts(), mismatches)
    check(report["balanced"] is True, "not balanced")
    check(report["mismatch_count"] == 3, "mismatch_count")
    check(report["counts"] == _full_counts(), "counts changed")
    check(report["mismatches"] == mismatches, "mismatches changed")
    empty = reconcile.build_report(_full_counts(), [])
    check(empty["balanced"] is True, "empty mismatches unbalanced")
    check(empty["mismatch_count"] == 0, "empty mismatch_count")


def d57_build_report_unbalanced_variants():
    base = _full_counts()
    variants = []
    counts = dict(base)
    counts["csv_target"] = 9
    variants.append(("csv short", counts))
    counts = dict(base)
    counts["cobol_target"] = 7
    variants.append(("cobol short", counts))
    counts = dict(base)
    counts["db2_source"] = 6
    variants.append(("db2 extra source", counts))
    counts = dict(base)
    counts["pdf_lines_target"] = 2
    variants.append(("pdf short", counts))
    counts = dict(base)
    counts["csv_rejected"] = 1
    variants.append(("csv rejected short", counts))
    for name, counts in variants:
        report = reconcile.build_report(counts, [])
        check(report["balanced"] is False,
              "%s reported balanced" % name)


def d58_balance_mismatch_fixture():
    csv_result = _fixture_csv()
    cobol = _fixture_cobol()["records"]
    mismatches = reconcile.find_balance_mismatches(
        csv_result["records"], cobol)
    check(len(mismatches) == 1, "mismatches: %d" % len(mismatches))
    check(mismatches[0] == {
        "source": "cobol-vs-csv", "key": "CUS-004",
        "detail": "balance differs: CSV 412.00 vs COBOL 421.00"},
        "mismatch: %s" % mismatches[0])


def d59_balance_mismatch_tolerance():
    csv_rows = [{"customer_id": "A", "balance_gbp": 100.00},
                {"customer_id": "B", "balance_gbp": 50.00},
                {"customer_id": "C", "balance_gbp": 7.50}]
    cobol_rows = [{"customer_id": "A", "balance_gbp": 100.004},
                  {"customer_id": "B", "balance_gbp": 50.00},
                  {"customer_id": "D", "balance_gbp": 9.99}]
    check(reconcile.find_balance_mismatches(csv_rows, cobol_rows) == [],
          "tolerance / one-sided ids produced mismatches")
    cobol_rows[0]["balance_gbp"] = 100.01
    mismatches = reconcile.find_balance_mismatches(csv_rows, cobol_rows)
    check(len(mismatches) == 1, "mismatches: %d" % len(mismatches))
    check(mismatches[0]["key"] == "A", "key")
    check("100.00" in mismatches[0]["detail"]
          and "100.01" in mismatches[0]["detail"],
          "detail: %s" % mismatches[0]["detail"])


def d60_report_markdown_and_write():
    report = reconcile.build_report(_full_counts(), [
        {"source": "csv", "key": "row 12", "detail": "bad amount"},
        {"source": "cobol-vs-csv", "key": "CUS-004",
         "detail": "balance differs: CSV 412.00 vs COBOL 421.00"},
    ])
    md = reconcile.report_markdown(report)
    check(md.startswith("# Reconciliation report\n"), "md header")
    check("| csv | 12 | 10 |" in md, "csv row: %s" % md)
    check("| cobol | 8 | 8 |" in md, "cobol row")
    check("| db2 | 5 | 5 |" in md, "db2 row")
    check("| pdf_lines | 3 | 3 |" in md, "pdf row")
    check("Balanced: yes" in md, "balanced line")
    check("CSV rejected with a reason: 2" in md, "rejected line")
    check("## Mismatches (2)" in md, "mismatch header")
    check("- [csv] row 12: bad amount" in md, "mismatch line")
    check("- [cobol-vs-csv] CUS-004: balance differs" in md,
          "mismatch line 2")
    empty_md = reconcile.report_markdown(
        reconcile.build_report(_full_counts(), []))
    check("## Mismatches (0)" in empty_md, "empty header")
    check("None." in empty_md, "empty mismatches line")
    check("Balanced: yes" in empty_md, "empty balanced")
    with tempfile.TemporaryDirectory() as tmp:
        out_dir = os.path.join(tmp, "nested", "report")
        returned = reconcile.write_report(report, out_dir)
        check(returned == os.path.join(out_dir, "reconciliation.md"),
              "write_report return: %s" % returned)
        with open(os.path.join(out_dir, "reconciliation.json")) as fh:
            loaded = json.load(fh)
        check(loaded == report, "json round-trip differs")
        with open(returned) as fh:
            check(fh.read() == md, "md round-trip differs")


# ------------------------------------------------------------------
# DAG / pipeline: D61-D65
# ------------------------------------------------------------------

def d61_dag_forced_failure_steps_and_resume():
    old = _set_env(INGESTOR_OCR_STUB="1",
                   INGESTOR_FAIL_TRANSFORM_ONCE="1")
    try:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_dag(tmp, "eval-run")
            check(result.status == "completed",
                  "status: %s" % result.status)
            check(result.workflow == "legacy-ingest",
                  "workflow: %s" % result.workflow)
            check(list(result.steps) == [
                "ingest_csv", "ingest_mainframe", "parse_pdf",
                "ocr_scan", "transform", "vector_store", "reconcile"],
                "step order: %s" % list(result.steps))
            check(os.path.exists(os.path.join(
                tmp, "eval-run", "checkpoint.json")),
                "no checkpoint.json")
            with open(os.path.join(tmp, "eval-run",
                                   "ledger.jsonl")) as fh:
                ledger = fh.read()
            check("step_retry" in ledger, "no step_retry")
            check("forced failure" in ledger, "no forced failure")
            with open(os.path.join(tmp, "eval-run", "report",
                                   "reconciliation.json")) as fh:
                report = json.load(fh)
            check(report["mismatch_count"] == 3, "mismatch_count")
            check(report["balanced"] is True, "not balanced")
            check(report["chunks"] == 24, "chunks: %s" % report["chunks"])
            resumed = Runner(build_workflow(), tmp).resume("eval-run")
            check(resumed.status == "completed",
                  "resume status: %s" % resumed.status)
            check(set(resumed.steps) == set(result.steps),
                  "resume steps differ: %s vs %s"
                  % (sorted(resumed.steps), sorted(result.steps)))
            check(len(resumed.steps) == 7, "resume step count")
    finally:
        _restore_env(old)


def d62_dag_clean_run_no_retry():
    old = _set_env(INGESTOR_OCR_STUB="1")
    try:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_dag(tmp, "clean-run")
            check(result.status == "completed",
                  "status: %s" % result.status)
            check(len(result.steps) == 7, "steps: %d" % len(result.steps))
            with open(os.path.join(tmp, "clean-run",
                                   "ledger.jsonl")) as fh:
                ledger = fh.read()
            check("step_retry" not in ledger,
                  "clean run retried a step")
            with open(os.path.join(tmp, "clean-run", "report",
                                   "reconciliation.json")) as fh:
                report = json.load(fh)
            check(report["balanced"] is True, "not balanced")
            check(report["trailer_count_matches"] is True, "trailer")
            check(report["scanned_pdf_routed_to_ocr"] is True, "ocr route")
            check(report["ocr_invoice_matches_text_pdf"] is True,
                  "ocr invoice match")
    finally:
        _restore_env(old)


def d63_pipeline_stub_full_report():
    with tempfile.TemporaryDirectory() as tmp:
        report = run_pipeline(base_dir=PROJECT_ROOT, out_dir=tmp,
                              ocr_fn=_stub_ocr)
        check(report["counts"] == _full_counts(),
              "counts: %s" % report["counts"])
        check(report["mismatch_count"] == 3, "mismatch_count")
        check(report["balanced"] is True, "not balanced")
        check(report["chunks"] == 24, "chunks: %s" % report["chunks"])
        check(report["transforms_applied"] == [
            "001_customers_typed.sql", "002_invoices_typed.sql",
            "003_customers_enriched.sql"],
            "transforms: %s" % report["transforms_applied"])
        check(os.path.exists(os.path.join(tmp, "ingestor.db")),
              "no ingestor.db")
        conn = sqlite3.connect(os.path.join(tmp, "ingestor.db"))
        try:
            check(conn.execute(
                "SELECT COUNT(*) FROM customers").fetchone()[0] == 10,
                "db customers")
            check(conn.execute(
                "SELECT COUNT(*) FROM chunks").fetchone()[0] == 24,
                "db chunks")
        finally:
            conn.close()


def d64_load_raw_idempotent():
    csv_result = _fixture_csv()
    invoice = _fixture_invoice()
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "r.db")
        _load_raw(db_path, csv_result["records"], invoice)
        _load_raw(db_path, csv_result["records"], invoice)
        conn = sqlite3.connect(db_path)
        try:
            check(conn.execute(
                "SELECT COUNT(*) FROM raw_customers").fetchone()[0] == 10,
                "raw_customers")
            check(conn.execute(
                "SELECT COUNT(*) FROM raw_invoices").fetchone()[0] == 1,
                "raw_invoices")
            check(conn.execute(
                "SELECT COUNT(*) FROM raw_invoice_lines").fetchone()[0]
                == 3, "raw_invoice_lines")
            row = conn.execute(
                "SELECT balance_gbp FROM raw_customers "
                "WHERE customer_id='CUS-009'").fetchone()
            check(row[0] == 3410.10, "raw CUS-009 balance")
        finally:
            conn.close()


def d65_pipeline_ocr_mismatch_flag():
    def wrong_ocr(pdf_path):
        text = _stub_ocr(pdf_path)[0]["text"]
        return [{"text": text.replace("INV-2021-0847", "INV-9999-9999"),
                 "seconds": 0.0}]

    with tempfile.TemporaryDirectory() as tmp:
        report = run_pipeline(base_dir=PROJECT_ROOT, out_dir=tmp,
                              ocr_fn=wrong_ocr)
        check(report["ocr_invoice_matches_text_pdf"] is False,
              "wrong OCR invoice still matched")
        check(report["balanced"] is True,
              "OCR mismatch unbalanced the report")
        check(report["mismatch_count"] == 3, "mismatch_count")
        check(report["scanned_pdf_routed_to_ocr"] is True, "ocr route")


# ------------------------------------------------------------------
# demo evidence: D66-D70
# ------------------------------------------------------------------

def _evidence_reconciliation():
    with open(os.path.join(EVIDENCE, "reconciliation.json")) as fh:
        return json.load(fh)


def d66_demo_evidence_reconciliation_counts():
    report = _evidence_reconciliation()
    check(report["counts"] == _full_counts(),
          "evidence counts: %s" % report["counts"])
    check(report["mismatch_count"] == 3, "mismatch_count")
    check(report["balanced"] is True, "evidence not balanced")
    check(report["chunks"] == 24, "chunks: %s" % report["chunks"])
    keys = {(m["source"], m["key"]) for m in report["mismatches"]}
    check(keys == {("csv", "row 12"), ("csv", "row 13"),
                   ("cobol-vs-csv", "CUS-004")},
          "mismatch keys: %s" % keys)


def d67_demo_evidence_markdown():
    with open(os.path.join(EVIDENCE, "reconciliation.md")) as fh:
        md = fh.read()
    check("# Reconciliation report" in md, "md header")
    check("| csv | 12 | 10 |" in md, "csv row")
    check("| cobol | 8 | 8 |" in md, "cobol row")
    check("| db2 | 5 | 5 |" in md, "db2 row")
    check("| pdf_lines | 3 | 3 |" in md, "pdf row")
    check("Balanced: yes" in md, "balanced line")
    check("## Mismatches (3)" in md, "mismatch header")
    check("CUS-004" in md, "CUS-004 missing from md")


def d68_demo_evidence_ocr_report_structure():
    with open(os.path.join(EVIDENCE, "ocr_report.json")) as fh:
        ocr_report = json.load(fh)
    check(ocr_report["model"] == ocr_mod.DEFAULT_MODEL,
          "model: %s" % ocr_report["model"])
    check(len(ocr_report["pages"]) == 2, "pages: %d"
          % len(ocr_report["pages"]))
    check("mean_word_accuracy" in ocr_report, "no mean accuracy")
    check(isinstance(ocr_report["mean_word_accuracy"], float),
          "mean accuracy not a float")
    check("all_fields_matched" in ocr_report, "no all_fields_matched")
    check(isinstance(ocr_report["all_fields_matched"], bool),
          "all_fields_matched not a bool")
    for page in ocr_report["pages"]:
        check(set(page.keys()) >= {"image", "word_accuracy",
                                   "fields_matched", "fields_missing",
                                   "seconds"},
              "page keys: %s" % sorted(page.keys()))
        check(isinstance(page["word_accuracy"], float), "accuracy type")
        check(0.0 <= page["word_accuracy"] <= 1.0, "accuracy range")
        check(len(page["fields_matched"])
              + len(page["fields_missing"]) == 6,
              "key fields total != 6 on %s" % page["image"])


def d69_demo_evidence_txt():
    with open(os.path.join(DEMO, "evidence.txt")) as fh:
        text = fh.read()
    check("DAG status: completed" in text, "no completed status")
    check("DAG steps: 7 completed" in text, "no 7 steps")
    check("Transform step: forced failure on attempt 1, succeeded "
          "on retry" in text, "no transform retry line")
    check("OCR model: muse-glimmer:30b-q4_K_M-dflash" in text,
          "no OCR model line")
    check("Reconciliation balanced: True" in text, "no balanced line")
    check("Reconciliation mismatches: 3" in text, "no mismatch line")
    check("Trailer count matches: True" in text, "no trailer line")
    check("Scanned PDF routed to OCR: True" in text, "no OCR route line")
    check("Vector store chunks: 24" in text, "no chunks line")


def d70_demo_run_ledger():
    run_dir = os.path.join(DEMO, "runs", "demo-run")
    check(os.path.exists(os.path.join(run_dir, "checkpoint.json")),
          "no demo checkpoint.json")
    with open(os.path.join(run_dir, "ledger.jsonl")) as fh:
        ledger = fh.read()
    check("step_retry" in ledger, "demo ledger has no step_retry")
    check("forced failure" in ledger, "demo ledger has no forced failure")
    check("transform" in ledger, "demo ledger has no transform")
    with open(os.path.join(run_dir, "report",
                           "reconciliation.json")) as fh:
        run_report = json.load(fh)
    check(run_report["counts"] == _evidence_reconciliation()["counts"],
          "demo run report counts differ from evidence")
    check(run_report["balanced"] is True, "demo run not balanced")


# ------------------------------------------------------------------
# Holdout: H01-H30. New scenarios, different synthetic inputs.
# ------------------------------------------------------------------

def h01_csv_holdout_synonyms():
    text = (
        "Cust ID,Customer Name,EMAIL,Signup Date,Balance,Status\n"
        "CUS-201,Pat Quinn,pat@example.com,2022-06-01,\"EUR 1,100.00\","
        "Active\n"
        "CUS-202,Quinn Rees,quinn@example.com,01/07/2022,250.00,ACTIVE\n"
        "CUS-203,Rae Sims,rae@example.com,2022.08.15,\"USD 99.95\","
        "overdue\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(_write_csv(tmp, text))
    check(result["columns"] == ["customer_id", "name", "email",
                                "signup_date", "balance_gbp", "status"],
          "columns: %s" % result["columns"])
    check(result["dropped_columns"] == [], "dropped: %s"
          % result["dropped_columns"])
    check(len(result["records"]) == 3, "records: %d" % len(result["records"]))
    check(result["errors"] == [], "errors: %s" % result["errors"])
    by_id = {r["customer_id"]: r for r in result["records"]}
    check(by_id["CUS-201"]["balance_gbp"] == 1100.00, "CUS-201 balance")
    check(by_id["CUS-202"]["signup_date"] == "2022-07-01", "CUS-202 date")
    check(by_id["CUS-203"]["signup_date"] == "2022-08-15", "CUS-203 date")
    check(by_id["CUS-203"]["balance_gbp"] == 99.95, "CUS-203 balance")
    check(by_id["CUS-203"]["status"] == "overdue", "CUS-203 status")


def h02_csv_holdout_blanks_and_bad_dates():
    text = (
        "customer_id,name,signup_date,balance_gbp\n"
        "CUS-201,Pat,2022-01-01,10.00\n"
        "\n"
        "CUS-202,Quinn,15/13/2022,20.00\n"
        "CUS-203,Rae,2022-02-30,30.00\n"
        "\n"
        "CUS-204,Sam,2022-03-01,40.00\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(_write_csv(tmp, text))
    check(result["skipped_blank"] == 2, "skipped: %d"
          % result["skipped_blank"])
    check(len(result["records"]) == 2, "records: %d" % len(result["records"]))
    check(len(result["errors"]) == 2, "errors: %d" % len(result["errors"]))
    check([e["row"] for e in result["errors"]] == [4, 5],
          "error rows: %s" % result["errors"])
    check({r["customer_id"] for r in result["records"]}
          == {"CUS-201", "CUS-204"}, "kept ids")


def h03_csv_holdout_duplicate_email():
    text = (
        "customer_id,name,email,balance_gbp\n"
        "CUS-201,Pat,shared@example.com,10.00\n"
        "CUS-202,Quinn,quinn@example.com,20.00\n"
        "CUS-203,Rae,shared@example.com,30.00\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(
            _write_csv(tmp, text), id_column="email")
    check(len(result["records"]) == 2, "records: %d" % len(result["records"]))
    check(len(result["errors"]) == 1, "errors: %d" % len(result["errors"]))
    check(result["errors"][0]["reason"]
          == "duplicate email shared@example.com",
          "reason: %s" % result["errors"][0]["reason"])
    check(result["errors"][0]["row"] == 4, "error row")


def h04_csv_holdout_currency_and_negative():
    text = (
        "customer_id,balance_gbp,status\n"
        "CUS-201,\"GBP 2,000.00\",active\n"
        "CUS-202,-45.00,overdue\n"
        "CUS-203,$0.99,active\n"
        "CUS-204,\u00a30.00,closed\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(_write_csv(tmp, text))
    check(result["errors"] == [], "errors: %s" % result["errors"])
    by_id = {r["customer_id"]: r for r in result["records"]}
    check(by_id["CUS-201"]["balance_gbp"] == 2000.00, "CUS-201")
    check(by_id["CUS-202"]["balance_gbp"] == -45.00, "CUS-202 negative")
    check(by_id["CUS-203"]["balance_gbp"] == 0.99, "CUS-203")
    check(by_id["CUS-204"]["balance_gbp"] == 0.00, "CUS-204")
    check(by_id["CUS-202"]["status"] == "overdue", "CUS-202 status")


def h05_csv_holdout_short_rows_and_extra():
    text = (
        "customer_id,name,email,signup_date,balance_gbp,status\n"
        "CUS-201,Pat,pat@example.com,2022-01-01,10.00,active,JUNK,JUNK2\n"
        "CUS-202,Quinn,quinn@example.com\n"
        "CUS-203,Rae,rae@example.com,2022-03-01,30.00,active\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        result = csvnorm.normalise_csv(_write_csv(tmp, text))
    check(len(result["records"]) == 2, "records: %d" % len(result["records"]))
    check(result["records"][0]["customer_id"] == "CUS-201",
          "extra cells broke the row")
    check(len(result["errors"]) == 1, "errors: %d" % len(result["errors"]))
    check(result["errors"][0]["row"] == 3, "error row")
    check("unparseable date ''" in result["errors"][0]["reason"],
          "reason: %s" % result["errors"][0]["reason"])


def h06_csv_holdout_no_id_check_and_empty():
    text = (
        "customer_id,name,balance_gbp\n"
        "CUS-201,Pat,10.00\n"
        "CUS-201,Pat,10.00\n"
        "CUS-201,Pat,10.00\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        path = _write_csv(tmp, text)
        result = csvnorm.normalise_csv(path, id_column=None)
        check(len(result["records"]) == 3,
              "records: %d" % len(result["records"]))
        check(result["errors"] == [], "errors")
        missing = csvnorm.normalise_csv(path, id_column="no_such_column")
        check(len(missing["records"]) == 3,
              "missing id column kept %d" % len(missing["records"]))
        check(missing["errors"] == [], "missing id column errors")


def _cobol_line(cid, name, pence, status, date):
    return ("%-10s%-20s%09d%-8s%s"
            % (cid, name, pence, status, date))


def h07_cobol_holdout_trailer_mismatch():
    text = "\n".join([
        "HDR" + "%-20s" % "TESTSYS" + "20220101",
        _cobol_line("CUS-201", "Pat Quinn", 110000, "ACTIVE", "20220601"),
        _cobol_line("CUS-202", "Quinn Rees", 25000, "ACTIVE", "20220701"),
        _cobol_line("CUS-203", "Rae Sims", 9995, "OVERDUE", "20220815"),
        "TRL%08d" % 4,
    ]) + "\n"
    parsed = mainframe.parse_cobol_export(text)
    check(parsed["header"] == {"system": "TESTSYS",
                               "export_date": "20220101"},
          "header: %s" % parsed["header"])
    check(len(parsed["records"]) == 3, "records: %d" % len(parsed["records"]))
    check(parsed["trailer_count"] == 4, "trailer: %s"
          % parsed["trailer_count"])
    check(parsed["trailer_count"] != len(parsed["records"]),
          "trailer wrongly matches")
    check(parsed["records"][2]["balance_gbp"] == 99.95, "CUS-203 balance")
    check(parsed["records"][2]["status"] == "overdue", "CUS-203 status")


def h08_cobol_holdout_no_header_blank_lines():
    text = "\n".join([
        "",
        _cobol_line("CUS-201", "Pat Quinn", 100, "ACTIVE", "20220601"),
        "",
        _cobol_line("CUS-202", "Quinn Rees", 0, "CLOSED", "20220701"),
        "",
    ]) + "\n"
    parsed = mainframe.parse_cobol_export(text)
    check(parsed["header"] is None, "header: %s" % parsed["header"])
    check(parsed["trailer_count"] is None, "trailer: %s"
          % parsed["trailer_count"])
    check(len(parsed["records"]) == 2, "records: %d" % len(parsed["records"]))
    check(parsed["records"][0]["balance_gbp"] == 1.00, "one penny")
    check(parsed["records"][1]["balance_gbp"] == 0.00, "zero pence")
    check(parsed["records"][1]["status"] == "closed", "closed status")


def h09_cobol_holdout_pence_edges():
    text = "\n".join([
        _cobol_line("CUS-201", "Pat Quinn", 1, "ACTIVE", "20220601"),
        _cobol_line("CUS-202", "Quinn Rees", 999999999, "ACTIVE",
                    "20220701"),
        _cobol_line("CUS-203", "Rae Sims", 100000000, "OVERDUE",
                    "20220815"),
    ]) + "\n"
    parsed = mainframe.parse_cobol_export(text)
    check(parsed["records"][0]["balance_gbp"] == 0.01, "1p")
    check(parsed["records"][1]["balance_gbp"] == 9999999.99, "max pence")
    check(parsed["records"][2]["balance_gbp"] == 1000000.00, "1m pounds")
    check(all(r["signup_date"].isdigit()
              and len(r["signup_date"]) == 8 for r in parsed["records"]),
          "signup format")


def h10_db2_holdout_synthetic_rows():
    rows = [
        {"customer_id": "CUS-201", "name": "Pat Quinn",
         "balance_gbp": 1100.00, "status": "active",
         "signup_date": "2022-06-01"},
        {"customer_id": "CUS-202", "name": "Quinn Rees",
         "balance_gbp": -12.50, "status": "overdue",
         "signup_date": "2022-07-01"},
    ]
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "db2.json")
        with open(path, "w") as fh:
            json.dump(rows, fh)
        conn = mainframe.MockDB2Connector(path)
        info = conn.connect()
        check(info == {"rows": 2, "mock": True}, "connect: %s" % info)
        got = conn.query("customers")
        check(got == rows, "rows: %s" % got)
        check(got[1]["balance_gbp"] == -12.50, "negative kept as-is")
        got[0]["name"] = "MUTATED"
        check(conn.query("customers")[0]["name"] == "Pat Quinn",
              "not copies")
        conn.close()
        try:
            conn.query("customers")
            raise AssertionError("query after close did not raise")
        except RuntimeError:
            pass


def h11_vsam_holdout_synthetic_file():
    text = "\n".join([
        "HDR" + "%-20s" % "HOLDOUT-SYS" + "20220301",
        _cobol_line("CUS-201", "Pat Quinn", 110000, "ACTIVE", "20220601"),
        _cobol_line("CUS-202", "Quinn Rees", 25000, "OVERDUE", "20220701"),
        "TRL%08d" % 2,
    ]) + "\n"
    with tempfile.TemporaryDirectory() as tmp:
        path = _write_text(tmp, "export.txt", text)
        conn = mainframe.MockVSAMConnector(path)
        try:
            conn.query("customers")
            raise AssertionError("query before connect did not raise")
        except RuntimeError:
            pass
        info = conn.connect()
        check(info == {"system": "HOLDOUT-SYS", "mock": True},
              "connect: %s" % info)
        rows = conn.query("customers")
        check(len(rows) == 2, "rows: %d" % len(rows))
        check(rows[1]["status"] == "overdue", "status")
        check(conn.trailer_count() == 2, "trailer")
        try:
            conn.query("orders")
            raise AssertionError("unknown table did not raise")
        except ValueError:
            pass
        conn.close()


def h12_pdf_holdout_synthetic_invoice():
    text = (
        "INVOICE INV-2022-0001\n"
        "Date: 2022-01-05\n"
        "Customer: CUS-077 Dana Fox\n"
        "\n"
        "Gadget X  Qty 3  Unit 25.00  Amount 75.00\n"
        "Gadget Y  Qty 10  Unit 2.50  Amount 25.00\n"
        "\n"
        "Total: 100.00\n"
    )
    invoice = pdfparse.parse_invoice(text)
    check(invoice is not None, "synthetic invoice did not parse")
    check(invoice["invoice_number"] == "INV-2022-0001", "number")
    check(invoice["invoice_date"] == "2022-01-05", "date")
    check(invoice["customer"] == "CUS-077 Dana Fox", "customer")
    check(len(invoice["lines"]) == 2, "lines")
    check(invoice["lines"][0] == {"description": "Gadget X",
                                  "quantity": 3, "unit_price": 25.00,
                                  "amount": 75.00}, "line 0")
    check(invoice["lines"][1]["amount"] == 25.00, "line 1 amount")
    check(invoice["total"] == 100.00, "total")


def h13_pdf_holdout_parse_rejects():
    check(pdfparse.parse_invoice(
        "INVOICE INV-1\nGadget X  Qty 1  Unit 5.00  Amount 5.00\n")
        is None, "missing total parsed")
    check(pdfparse.parse_invoice(
        "Date: 2022-01-05\nTotal: 5.00\n") is None,
        "missing number parsed")
    check(pdfparse.parse_invoice("INVOICE") is None,
          "bare INVOICE word parsed")
    check(pdfparse.parse_invoice("random words only") is None,
          "random text parsed")
    check(pdfparse.parse_invoice(
        "INVOICE INV-2\nTotal: 0.00\n") is not None,
        "zero-total invoice rejected")


def h14_pdf_holdout_missing_date_customer():
    text = (
        "INVOICE INV-2022-0002\n"
        "\n"
        "Gadget X  Qty 1  Unit 5.00  Amount 5.00\n"
        "\n"
        "Total: 5.00\n"
    )
    invoice = pdfparse.parse_invoice(text)
    check(invoice is not None, "did not parse")
    check(invoice["invoice_number"] == "INV-2022-0002", "number")
    check(invoice["invoice_date"] is None, "date not None")
    check(invoice["customer"] is None, "customer not None")
    check(len(invoice["lines"]) == 1, "lines")
    check(invoice["total"] == 5.00, "total")


def h15_pdf_holdout_generated_pdfs():
    from reportlab.lib.pagesizes import A4
    from reportlab.pdfgen import canvas
    with tempfile.TemporaryDirectory() as tmp:
        text_path = os.path.join(tmp, "made.pdf")
        c = canvas.Canvas(text_path, pagesize=A4)
        c.drawString(72, 750, "INVOICE INV-2022-0003")
        c.drawString(72, 730, "Date: 2022-02-02")
        c.drawString(72, 710, "Customer: CUS-088 Eli Moss")
        c.drawString(72, 690, "Gadget Z  Qty 2  Unit 40.00  Amount 80.00")
        c.drawString(72, 670, "Total: 80.00")
        c.showPage()
        c.save()
        check(pdfparse.page_count(text_path) == 1, "made page count")
        check(pdfparse.is_scanned(text_path) is False,
              "generated text PDF flagged scanned")
        invoice = pdfparse.parse_invoice(
            pdfparse.extract_text(text_path))
        check(invoice is not None, "generated PDF did not parse")
        check(invoice["invoice_number"] == "INV-2022-0003", "number")
        check(invoice["total"] == 80.00, "total")
        check(len(invoice["lines"]) == 1, "lines")
        blank_path = os.path.join(tmp, "blank.pdf")
        c = canvas.Canvas(blank_path, pagesize=A4)
        c.rect(72, 700, 200, 100, stroke=1, fill=0)
        c.showPage()
        c.save()
        check(pdfparse.page_count(blank_path) == 1, "blank page count")
        check(pdfparse.extract_text(blank_path).strip() == "",
              "blank PDF yielded text")
        check(pdfparse.is_scanned(blank_path) is True,
              "blank PDF not scanned")


def h16_transforms_holdout_synthetic_load():
    records = [
        {"customer_id": "CUS-201", "name": "Pat Quinn",
         "email": "pat@example.com", "signup_date": "2022-06-01",
         "balance_gbp": 1100.00, "status": "active"},
        {"customer_id": "CUS-202", "name": "Quinn Rees",
         "email": "quinn@example.com", "signup_date": "2022-07-01",
         "balance_gbp": 250.00, "status": "overdue"},
        {"customer_id": "CUS-203", "name": "Rae Sims",
         "email": "rae@example.com", "signup_date": "2022-08-15",
         "balance_gbp": 99.95, "status": "closed"},
    ]
    invoice = {"invoice_number": "INV-2022-0001",
               "invoice_date": "2022-01-05",
               "customer": "CUS-201 Pat Quinn",
               "lines": [{"description": "Gadget X", "quantity": 3,
                          "unit_price": 25.00, "amount": 75.00},
                         {"description": "Gadget Y", "quantity": 10,
                          "unit_price": 2.50, "amount": 25.00}],
               "total": 100.00}
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "t.db")
        _load_raw(db_path, records, invoice)
        applied = run_transforms(db_path)
        check(len(applied) == 3, "applied: %s" % applied)
        conn = sqlite3.connect(db_path)
        try:
            check(conn.execute(
                "SELECT COUNT(*) FROM customers").fetchone()[0] == 3,
                "customers")
            check(conn.execute(
                "SELECT COUNT(*) FROM invoice_lines").fetchone()[0] == 2,
                "lines")
            total = conn.execute(
                "SELECT invoiced_total FROM customers_enriched "
                "WHERE customer_id = 'CUS-201'").fetchone()[0]
            check(abs(total - 100.00) < 0.005, "CUS-201 total: %s" % total)
            check(conn.execute(
                "SELECT invoiced_total FROM customers_enriched "
                "WHERE customer_id = 'CUS-202'").fetchone()[0] == 0.0,
                "CUS-202 total")
            check(conn.execute(
                "SELECT invoiced_total FROM customers_enriched "
                "WHERE customer_id = 'CUS-203'").fetchone()[0] == 0.0,
                "CUS-203 total")
        finally:
            conn.close()


def h17_transforms_holdout_applied_table():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = _fresh_db(tmp)
        run_transforms(db_path)
        conn = sqlite3.connect(db_path)
        try:
            rows = conn.execute(
                "SELECT name FROM applied_transforms ORDER BY rowid"
                ).fetchall()
            check(rows == [("001_customers_typed.sql",),
                           ("002_invoices_typed.sql",),
                           ("003_customers_enriched.sql",)],
                  "applied rows: %s" % rows)
            check(conn.execute(
                "SELECT COUNT(*) FROM applied_transforms").fetchone()[0]
                == 3, "applied count")
        finally:
            conn.close()
        check(run_transforms(db_path) == [], "second run not a no-op")


def h18_transforms_holdout_custom_dir():
    import shutil
    with tempfile.TemporaryDirectory() as tmp:
        cdir = os.path.join(tmp, "tr")
        os.makedirs(cdir)
        for name in ("001_customers_typed.sql",
                     "002_invoices_typed.sql"):
            shutil.copy(os.path.join(
                PROJECT_ROOT, "ingestor", "transforms", name), cdir)
        with open(os.path.join(cdir, "manifest.json"), "w") as fh:
            json.dump({"transforms": ["001_customers_typed.sql",
                                      "002_invoices_typed.sql"]}, fh)
        db_path = _fresh_db(tmp)
        applied = run_transforms(db_path, transforms_dir=cdir)
        check(applied == ["001_customers_typed.sql",
                          "002_invoices_typed.sql"],
              "applied: %s" % applied)
        conn = sqlite3.connect(db_path)
        try:
            check(conn.execute(
                "SELECT COUNT(*) FROM customers").fetchone()[0] == 10,
                "customers")
            check(conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE "
                "name='customers_enriched'").fetchone()[0] == 0,
                "003 ran despite not being in the manifest")
            check(conn.execute(
                "SELECT COUNT(*) FROM invoice_lines").fetchone()[0] == 3,
                "lines")
        finally:
            conn.close()


def h19_chunk_holdout_boundaries():
    check(len(chunk_text("y" * 400)) == 1, "400")
    chunks = chunk_text("y" * 401)
    check(len(chunks) == 2, "401: %d" % len(chunks))
    check(chunks[1] == "y" * 51, "401 tail")
    chunks = chunk_text("cd " * 250)
    check(len(chunks) == 2, "cd*250: %d" % len(chunks))
    check(chunks[1][:50] == chunks[0][-50:], "overlap 50")
    check(chunk_text("five  six\tseven\neight") == ["five six seven eight"],
          "collapse")
    check(chunk_text("z") == ["z"], "single char")
    check(chunk_text(" " * 10) == [], "spaces only")


def h20_search_holdout_synthetic_store():
    with tempfile.TemporaryDirectory() as tmp:
        store = ChunkedVectorStore(os.path.join(tmp, "s.db"))
        try:
            store.add_record("csv", "CUS-201",
                             "customer id CUS-201. name Pat Quinn. "
                             "status active. red widget")
            store.add_record("csv", "CUS-202",
                             "customer id CUS-202. name Quinn Rees. "
                             "status overdue. blue gadget")
            store.add_record("csv", "CUS-203",
                             "customer id CUS-203. name Rae Sims. "
                             "status closed. red gadget")
            hits = store.search("red widget")
            check([h["source_id"] for h in hits] == ["CUS-201"],
                  "red widget: %s" % hits)
            hits = store.search("red gadget")
            check([h["source_id"] for h in hits] == ["CUS-203"],
                  "red gadget: %s" % hits)
            check(store.search("red") != [] and
                  len(store.search("red")) == 2, "red: %s"
                  % store.search("red"))
            check(store.search("RED WIDGET")[0]["source_id"] == "CUS-201",
                  "case-insensitive")
            check(store.search("red blue") == [], "AND across records")
            check(len(store.search("gadget", limit=1)) == 1, "limit")
            check(store.search("purple") == [], "no match")
        finally:
            store.close()


def h21_add_record_holdout_indexes():
    with tempfile.TemporaryDirectory() as tmp:
        store = ChunkedVectorStore(os.path.join(tmp, "s.db"))
        try:
            n = store.add_record("db2", "CUS-201", "word " * 200)
            check(n == 3, "chunks: %d" % n)
            n = store.add_record("invoice", "INV-1", "tiny invoice text")
            check(n == 1, "invoice chunks: %d" % n)
            check(store.chunk_count() == 4, "total: %d"
                  % store.chunk_count())
            conn = sqlite3.connect(os.path.join(tmp, "s.db"))
            try:
                rows = conn.execute(
                    "SELECT source, source_id, chunk_index FROM chunks "
                    "ORDER BY id").fetchall()
                check(rows == [("db2", "CUS-201", 0),
                               ("db2", "CUS-201", 1),
                               ("db2", "CUS-201", 2),
                               ("invoice", "INV-1", 0)],
                      "rows: %s" % rows)
            finally:
                conn.close()
            inv_text = record_text("invoice", {
                "invoice_number": "INV-2022-0001",
                "invoice_date": "2022-01-05",
                "lines": [{"description": "Gadget X", "quantity": 3,
                           "amount": 75.00}],
                "total": 75.00})
            check("Invoice INV-2022-0001 dated 2022-01-05" in inv_text,
                  "invoice text: %s" % inv_text)
            check("Gadget X quantity 3 amount 75.00" in inv_text,
                  "invoice line text")
        finally:
            store.close()


def h22_embedding_holdout_live_and_dead():
    check(try_embed("test", ollama_url="http://127.0.0.1:1",
                    timeout=5) is None, "dead embed not None")
    vec = try_embed("red widget overdue balance")
    check(isinstance(vec, list) and len(vec) == 1024,
          "live embed len: %s"
          % (len(vec) if isinstance(vec, list) else vec))
    vec2 = try_embed("red widget overdue balance")
    check(vec == vec2, "embedding not deterministic")
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "s.db")
        store = ChunkedVectorStore(db_path)
        try:
            store.add_record("csv", "CUS-201", "short text", embed=True)
        finally:
            store.close()
        conn = sqlite3.connect(db_path)
        try:
            stored = json.loads(conn.execute(
                "SELECT embedding FROM chunks").fetchone()[0])
            check(len(stored) == 1024, "stored len: %d" % len(stored))
        finally:
            conn.close()


def h23_reconcile_holdout_unbalanced():
    base = {"csv_source": 20, "csv_target": 18, "csv_rejected": 2,
            "cobol_source": 6, "cobol_target": 6,
            "db2_source": 4, "db2_target": 4,
            "pdf_lines_source": 2, "pdf_lines_target": 2}
    check(reconcile.build_report(base, [])["balanced"] is True,
          "holdout base unbalanced")
    for key, value in (("csv_source", 21), ("csv_target", 17),
                       ("csv_rejected", 1), ("cobol_source", 7),
                       ("cobol_target", 5), ("db2_source", 5),
                       ("db2_target", 3), ("pdf_lines_source", 3),
                       ("pdf_lines_target", 1)):
        counts = dict(base)
        counts[key] = value
        check(reconcile.build_report(counts, [])["balanced"] is False,
              "%s=%s reported balanced" % (key, value))
    report = reconcile.build_report(base, [
        {"source": "csv", "key": "row 5", "detail": "bad"}])
    check(report["mismatch_count"] == 1, "mismatch_count")
    check(report["balanced"] is True, "mismatch unbalanced the report")


def h24_reconcile_holdout_mismatch_finder():
    csv_rows = [{"customer_id": "CUS-201", "balance_gbp": 1100.00},
                {"customer_id": "CUS-202", "balance_gbp": 250.00},
                {"customer_id": "CUS-203", "balance_gbp": 99.95}]
    cobol_rows = [{"customer_id": "CUS-201", "balance_gbp": 1100.00},
                  {"customer_id": "CUS-202", "balance_gbp": 255.00},
                  {"customer_id": "CUS-203", "balance_gbp": 99.00},
                  {"customer_id": "CUS-204", "balance_gbp": 5.00}]
    mismatches = reconcile.find_balance_mismatches(csv_rows, cobol_rows)
    check(len(mismatches) == 2, "mismatches: %d" % len(mismatches))
    check({m["key"] for m in mismatches} == {"CUS-202", "CUS-203"},
          "keys: %s" % mismatches)
    check(all(m["source"] == "cobol-vs-csv" for m in mismatches),
          "sources")
    check(any("CSV 250.00 vs COBOL 255.00" in m["detail"]
              for m in mismatches), "detail: %s" % mismatches)
    check(reconcile.find_balance_mismatches([], cobol_rows) == [],
          "empty csv produced mismatches")
    check(reconcile.find_balance_mismatches(csv_rows, []) == [],
          "empty cobol produced mismatches")


def h25_reconcile_holdout_markdown():
    counts = {"csv_source": 20, "csv_target": 18, "csv_rejected": 2,
              "cobol_source": 6, "cobol_target": 6,
              "db2_source": 4, "db2_target": 4,
              "pdf_lines_source": 2, "pdf_lines_target": 2}
    report = reconcile.build_report(counts, [
        {"source": "csv", "key": "row 5", "detail": "bad amount"},
        {"source": "cobol-vs-csv", "key": "CUS-202",
         "detail": "balance differs: CSV 250.00 vs COBOL 255.00"},
    ])
    md = reconcile.report_markdown(report)
    check("| csv | 20 | 18 |" in md, "csv row")
    check("| pdf_lines | 2 | 2 |" in md, "pdf row")
    check("Balanced: yes" in md, "balanced yes")
    check("CSV rejected with a reason: 2" in md, "rejected line")
    check("## Mismatches (2)" in md, "header")
    check("- [cobol-vs-csv] CUS-202: balance differs" in md, "line 2")
    bad = dict(counts)
    bad["csv_target"] = 17
    md_bad = reconcile.report_markdown(
        reconcile.build_report(bad, []))
    check("Balanced: no" in md_bad, "unbalanced line")
    check("## Mismatches (0)" in md_bad, "zero header")
    check("None." in md_bad, "None line")


def h26_reconcile_holdout_write_report():
    report = reconcile.build_report(
        {"csv_source": 3, "csv_target": 3, "csv_rejected": 0,
         "cobol_source": 1, "cobol_target": 1,
         "db2_source": 0, "db2_target": 0,
         "pdf_lines_source": 0, "pdf_lines_target": 0}, [])
    with tempfile.TemporaryDirectory() as tmp:
        out_dir = os.path.join(tmp, "a", "b", "c")
        returned = reconcile.write_report(report, out_dir)
        check(os.path.isdir(out_dir), "nested dir not created")
        check(returned.endswith("reconciliation.md"), "return: %s"
              % returned)
        with open(os.path.join(out_dir, "reconciliation.json")) as fh:
            loaded = json.load(fh)
        check(loaded == report, "json differs")
        with open(returned) as fh:
            md = fh.read()
        check("Balanced: yes" in md, "md balanced")
        check("| csv | 3 | 3 |" in md, "md csv row")


def h27_workflow_structure():
    wf = build_workflow()
    check(wf.name == "legacy-ingest", "name: %s" % wf.name)
    check([s.name for s in wf.steps] == [
        "ingest_csv", "ingest_mainframe", "parse_pdf", "ocr_scan",
        "transform", "vector_store", "reconcile"],
        "steps: %s" % [s.name for s in wf.steps])
    by_name = {s.name: s for s in wf.steps}
    check(by_name["parse_pdf"].depends_on == ("ingest_csv",),
          "parse_pdf deps")
    check(by_name["ocr_scan"].depends_on == ("parse_pdf",), "ocr deps")
    check(by_name["transform"].depends_on
          == ("ingest_csv", "parse_pdf"), "transform deps")
    check(by_name["transform"].max_attempts == 3, "transform attempts")
    check(by_name["transform"].base_delay == 0.5, "transform delay")
    check(by_name["transform"].backoff_factor == 2.0, "transform backoff")
    check(by_name["vector_store"].depends_on
          == ("transform", "ingest_mainframe"), "vector deps")
    check(by_name["reconcile"].depends_on
          == ("vector_store", "ocr_scan"), "reconcile deps")
    check(by_name["ingest_csv"].max_attempts == 1, "csv attempts")
    check(by_name["ingest_mainframe"].depends_on == (), "mainframe deps")


def h28_pipeline_holdout_empty_ocr():
    def empty_ocr(pdf_path):
        return [{"text": "", "seconds": 0.0}]

    with tempfile.TemporaryDirectory() as tmp:
        report = run_pipeline(base_dir=PROJECT_ROOT, out_dir=tmp,
                              ocr_fn=empty_ocr)
        check(report["ocr_invoice_matches_text_pdf"] is False,
              "empty OCR matched")
        check(report["balanced"] is True, "not balanced")
        check(report["mismatch_count"] == 3, "mismatch_count")
        check(report["chunks"] == 24, "chunks: %s" % report["chunks"])
        check(report["counts"]["csv_source"] == 12, "csv_source")
        check(os.path.exists(os.path.join(tmp, "reconciliation.json")),
              "no json")


def h29_pipeline_holdout_no_invoice():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "n.db")
        csv_result = _fixture_csv()
        _load_raw(db_path, csv_result["records"], None)
        applied = run_transforms(db_path)
        check(len(applied) == 3, "applied: %s" % applied)
        conn = sqlite3.connect(db_path)
        try:
            check(conn.execute(
                "SELECT COUNT(*) FROM customers").fetchone()[0] == 10,
                "customers")
            check(conn.execute(
                "SELECT COUNT(*) FROM invoices").fetchone()[0] == 0,
                "invoices")
            check(conn.execute(
                "SELECT COUNT(*) FROM invoice_lines").fetchone()[0] == 0,
                "lines")
            check(conn.execute(
                "SELECT COUNT(*) FROM customers_enriched "
                "WHERE invoiced_total != 0.0").fetchone()[0] == 0,
                "enriched non-zero")
        finally:
            conn.close()


def h30_demo_holdout_evidence_flags():
    report = _evidence_reconciliation()
    check(report["trailer_count_matches"] is True, "trailer flag")
    check(report["scanned_pdf_routed_to_ocr"] is True, "ocr route flag")
    check(report["chunks"] == 24, "chunks: %s" % report["chunks"])
    with open(os.path.join(EVIDENCE, "ocr_report.json")) as fh:
        ocr_report = json.load(fh)
    check({p["image"] for p in ocr_report["pages"]}
          == {"invoice_scan.png", "statement_scan.png"},
          "ocr pages: %s" % ocr_report["pages"])
    check(ocr_report["all_fields_matched"] in (True, False),
          "all_fields_matched not a bool")


DEV_CASES = [
    ("D01", "messy CSV normalisation (E1)", d01_messy_csv_e1),
    ("D02", "COBOL fixed-width export (E2)", d02_cobol_export_e2),
    ("D03", "mock mainframe connectors (E3)", d03_mock_connectors_e3),
    ("D04", "text PDF parsing (E4)", d04_text_pdf_e4),
    ("D05", "scanned PDF detection (E5)", d05_scanned_pdf_detection_e5),
    ("D06", "OCR accuracy glimmer (E6)", d06_ocr_accuracy_e6),
    ("D07", "dbt-style SQL transforms (E7)", d07_sql_transforms_e7),
    ("D08", "chunked vector store (E8)", d08_vector_store_e8),
    ("D09", "reconciliation (E9)", d09_reconciliation_e9),
    ("D10", "P1 DAG end to end (E10)", d10_dag_end_to_end_e10),
    ("D11", "full pipeline demo (E11)", d11_full_pipeline_demo_e11),
    ("D12", "repair_header units", d12_repair_header_units),
    ("D13", "repair_headers duplicates", d13_repair_headers_duplicates),
    ("D14", "coerce_date formats", d14_coerce_date_formats),
    ("D15", "coerce_float variants", d15_coerce_float_variants),
    ("D16", "coerce_value per column", d16_coerce_value_per_column),
    ("D17", "synthetic CSV synonyms", d17_synthetic_csv_synonyms),
    ("D18", "blank rows skipped", d18_blank_rows_skipped),
    ("D19", "bad date rows rejected", d19_bad_date_rows_rejected),
    ("D20", "duplicate id repeated", d20_duplicate_id_repeated),
    ("D21", "short and extra cells", d21_short_and_extra_cells),
    ("D22", "id_column options", d22_id_column_options),
    ("D23", "empty and header-only CSV", d23_empty_and_header_only_csv),
    ("D24", "fixture CSV spot values", d24_fixture_csv_spot_values),
    ("D25", "fixture CSV error detail", d25_fixture_csv_error_detail),
    ("D26", "COBOL all records", d26_cobol_all_records),
    ("D27", "COBOL header trailer", d27_cobol_header_trailer),
    ("D28", "VSAM connector cycle", d28_vsam_connector_cycle),
    ("D29", "DB2 connector cycle", d29_db2_connector_cycle),
    ("D30", "connector interface", d30_connector_interface),
    ("D31", "mock honesty and fixture dir",
     d31_mock_honesty_and_fixture_dir),
    ("D32", "DB2 fixture content", d32_db2_fixture_content),
    ("D33", "COBOL vs CSV balances", d33_cobol_vs_csv_balances),
    ("D34", "text PDF extraction", d34_text_pdf_extraction),
    ("D35", "invoice line details", d35_invoice_line_details),
    ("D36", "parse_invoice rejects", d36_parse_invoice_rejects),
    ("D37", "scanned thresholds", d37_scanned_thresholds),
    ("D38", "missing PDF", d38_missing_pdf),
    ("D39", "ground truth text parses", d39_ground_truth_text_parses),
    ("D40", "OCR text parses to invoice", d40_ocr_text_parses_to_invoice),
    ("D41", "ocr_pdf renders pages", d41_ocr_pdf_renders_pages),
    ("D42", "OCR pure helpers", d42_ocr_pure_helpers),
    ("D43", "manifest order and applied table",
     d43_manifest_order_and_applied_table),
    ("D44", "customers table typed", d44_customers_table_typed),
    ("D45", "invoices and lines", d45_invoices_and_lines),
    ("D46", "customers enriched totals", d46_customers_enriched_totals),
    ("D47", "rerun after clearing applied guard",
     d47_rerun_after_clearing_applied_guard),
    ("D48", "transforms empty raw load", d48_transforms_empty_raw_load),
    ("D49", "chunk_text units", d49_chunk_text_units),
    ("D50", "add_record chunk indexes", d50_add_record_chunk_indexes),
    ("D51", "search semantics", d51_search_semantics),
    ("D52", "record_text shapes", d52_record_text_shapes),
    ("D53", "all feeds chunk count and search",
     d53_all_feeds_chunk_count_and_search),
    ("D54", "search by id and name", d54_search_by_id_and_name),
    ("D55", "embedding leg degrades", d55_embedding_leg_degrades),
    ("D56", "build_report balanced", d56_build_report_balanced),
    ("D57", "build_report unbalanced variants",
     d57_build_report_unbalanced_variants),
    ("D58", "balance mismatch fixture", d58_balance_mismatch_fixture),
    ("D59", "balance mismatch tolerance", d59_balance_mismatch_tolerance),
    ("D60", "report markdown and write", d60_report_markdown_and_write),
    ("D61", "DAG forced failure steps and resume",
     d61_dag_forced_failure_steps_and_resume),
    ("D62", "DAG clean run no retry", d62_dag_clean_run_no_retry),
    ("D63", "pipeline stub full report", d63_pipeline_stub_full_report),
    ("D64", "load_raw idempotent", d64_load_raw_idempotent),
    ("D65", "pipeline OCR mismatch flag", d65_pipeline_ocr_mismatch_flag),
    ("D66", "demo evidence reconciliation counts",
     d66_demo_evidence_reconciliation_counts),
    ("D67", "demo evidence markdown", d67_demo_evidence_markdown),
    ("D68", "demo evidence OCR report structure",
     d68_demo_evidence_ocr_report_structure),
    ("D69", "demo evidence txt", d69_demo_evidence_txt),
    ("D70", "demo run ledger", d70_demo_run_ledger),
]

HOLDOUT_CASES = [
    ("H01", "CSV holdout synonyms", h01_csv_holdout_synonyms),
    ("H02", "CSV holdout blanks and bad dates",
     h02_csv_holdout_blanks_and_bad_dates),
    ("H03", "CSV holdout duplicate email", h03_csv_holdout_duplicate_email),
    ("H04", "CSV holdout currency and negative",
     h04_csv_holdout_currency_and_negative),
    ("H05", "CSV holdout short rows and extra",
     h05_csv_holdout_short_rows_and_extra),
    ("H06", "CSV holdout no id check and empty",
     h06_csv_holdout_no_id_check_and_empty),
    ("H07", "COBOL holdout trailer mismatch",
     h07_cobol_holdout_trailer_mismatch),
    ("H08", "COBOL holdout no header blank lines",
     h08_cobol_holdout_no_header_blank_lines),
    ("H09", "COBOL holdout pence edges", h09_cobol_holdout_pence_edges),
    ("H10", "DB2 holdout synthetic rows", h10_db2_holdout_synthetic_rows),
    ("H11", "VSAM holdout synthetic file", h11_vsam_holdout_synthetic_file),
    ("H12", "PDF holdout synthetic invoice",
     h12_pdf_holdout_synthetic_invoice),
    ("H13", "PDF holdout parse rejects", h13_pdf_holdout_parse_rejects),
    ("H14", "PDF holdout missing date customer",
     h14_pdf_holdout_missing_date_customer),
    ("H15", "PDF holdout generated PDFs", h15_pdf_holdout_generated_pdfs),
    ("H16", "transforms holdout synthetic load",
     h16_transforms_holdout_synthetic_load),
    ("H17", "transforms holdout applied table",
     h17_transforms_holdout_applied_table),
    ("H18", "transforms holdout custom dir",
     h18_transforms_holdout_custom_dir),
    ("H19", "chunk holdout boundaries", h19_chunk_holdout_boundaries),
    ("H20", "search holdout synthetic store",
     h20_search_holdout_synthetic_store),
    ("H21", "add_record holdout indexes", h21_add_record_holdout_indexes),
    ("H22", "embedding holdout live and dead",
     h22_embedding_holdout_live_and_dead),
    ("H23", "reconcile holdout unbalanced",
     h23_reconcile_holdout_unbalanced),
    ("H24", "reconcile holdout mismatch finder",
     h24_reconcile_holdout_mismatch_finder),
    ("H25", "reconcile holdout markdown", h25_reconcile_holdout_markdown),
    ("H26", "reconcile holdout write report",
     h26_reconcile_holdout_write_report),
    ("H27", "workflow structure", h27_workflow_structure),
    ("H28", "pipeline holdout empty OCR", h28_pipeline_holdout_empty_ocr),
    ("H29", "pipeline holdout no invoice",
     h29_pipeline_holdout_no_invoice),
    ("H30", "demo holdout evidence flags", h30_demo_holdout_evidence_flags),
]
