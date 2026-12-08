# Eval case: Unstructured Legacy Ingestor

Frozen 24 Nov 2026, before any implementation code was written. This file
is the pass bar. Code was built to it, not the other way round.

## Fixture set

All source data is synthetic, generated for this build. There is no real
customer data, no real mainframe, and no real legacy system behind any of
it. The mock mainframe connectors return fixture rows only.

- `fixtures/customers_messy.csv`: 12 data rows. Messy headers (mixed case,
  spaces, a duplicate column, a synonym header), dates in three formats,
  amounts with pound signs and commas, one blank row, one row with a
  non-numeric amount, one duplicate customer id.
- `fixtures/cobol_export.txt`: fixed-width COBOL-style export. One header
  record, 8 detail records, one trailer record stating the detail count.
- `fixtures/mainframe_customers.json`: 5 DB2-style fixture rows.
- `fixtures/invoice_text.pdf`: text PDF, one invoice, 3 line items.
- `fixtures/scanned_invoice.pdf`: image-only PDF of the same invoice
  (no extractable text layer). Ground truth text in
  `fixtures/scanned_invoice_ground_truth.txt`.
- `fixtures/statement_scan.png`: second scanned page image, a bank
  statement excerpt, 6 key fields. Ground truth in
  `fixtures/statement_ground_truth.txt`.

## Eval cases

| ID | Case | Pass condition |
|----|------|----------------|
| E1 | Messy CSV normalisation | Headers repaired to `customer_id, name, email, signup_date, balance_gbp, status`. 10 clean rows typed (dates as ISO dates, balances as floats). Exactly 2 rows rejected with reasons: one non-numeric amount, one duplicate customer id. The blank row is skipped, not counted as an error. |
| E2 | COBOL fixed-width export | All 8 detail records parsed with correct fields. Trailer count (8) matches the parsed detail count. Header record fields parsed. |
| E3 | Mock mainframe connectors | `MockVSAMConnector` and `MockDB2Connector` both implement the same `MainframeConnector` interface (`connect`, `query`, `close`), both return rows as dicts with identical keys, and both state in code and in the README that they are mocks with no live mainframe behind them. |
| E4 | Text PDF parsing | `invoice_text.pdf` yields extractable text via pypdf (pdftotext fallback). The parser returns 3 line items with correct descriptions, quantities and amounts, and the invoice total 1,247.50. |
| E5 | Scanned PDF detection | `scanned_invoice.pdf` yields no usable extractable text, is classified as scanned, and is routed to the OCR leg. The text PDF is not routed to OCR. |
| E6 | OCR accuracy (glimmer) | On the two fixture page images, word accuracy is at least 0.90 on each page, and all 6 key fields per page are reproduced exactly (invoice number, invoice date, 3 line amounts and total on page 1; account number, statement date, opening balance, closing balance, payment reference and payment amount on page 2). Accuracy is a measured number printed by the demo, not an assumption. |
| E7 | dbt-style SQL transforms | The three transform files run in manifest order against SQLite, create the typed `customers` and `invoices` tables, and a second run is a no-op (manifest table records them as applied). |
| E8 | Chunked vector store | Ingested records chunk into at least 10 chunks. A keyword search for `overdue balance` returns the chunk containing customer CUS-004. A search for a term that appears nowhere returns zero chunks. |
| E9 | Reconciliation | The report lists source row counts (CSV 12, COBOL 8, DB2 5, PDF invoice 3 lines) and target row counts, and its mismatch list contains exactly 3 mismatches: the 2 CSV rejects (one non-numeric amount, one duplicate customer id) and the 1 COBOL record whose balance differs from the CSV record for the same customer id. No mismatch is silently dropped. |
| E10 | P1 DAG end to end | The pipeline DAG runs through P1's runner: all 7 steps complete, a forced failure in the `transform` step fails once and succeeds on retry with backoff, and a resume after completion is a no-op. |
| E11 | Full pipeline demo | `demo/run_demo.py` runs end to end: a scanned PDF and a messy CSV go in, typed records come out, the reconciliation report is written to `demo/evidence/`, and the demo prints the measured OCR accuracy and the reconciliation counts. |
| E12 | Unslop gate | The README passes `unslop review` with zero findings. |

## Pass thresholds

- All 12 eval cases pass. No partial credit: a case passes only when every
  check inside it passes.
- The unit test suite reports its own passed and total counts. Every unit
  test must pass. The OCR test (E6) runs against the live glimmer model on
  Ollama; if Ollama is unreachable the test fails honestly, it is not
  skipped, because OCR accuracy is a measured claim of this build.
- The end-to-end demo runs on the Spark and writes its evidence files.

## What this eval does not cover

- No real mainframe, SAP, Oracle or COBOL system. The connectors are mocks
  by design; nothing here proves a live legacy integration.
- No tesseract. OCR is the glimmer vision leg only; accuracy is measured
  on clean rendered fixtures, not on degraded real scans.
- No Airflow and no dbt. The orchestrator is agentic P1's DAG engine and
  the transforms are plain SQL files run in order with a manifest.
- No load, latency or scale claim. Timings in the demo are wall time on
  this box for the fixture set only.
- No embedding-quality claim. The vector store is chunking plus keyword
  search, with an optional bge-m3 embedding leg that degrades to
  keyword-only when Ollama embeddings are unavailable.
