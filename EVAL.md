# Eval case: Unstructured Legacy Ingestor

Frozen 24 Nov 2026, before any implementation code was written. This file
is the pass bar. Code was built to it, not the other way round.

Version 2 of this eval (100 cases, 70 dev / 30 holdout) was frozen
7 Dec 2026; see `eval/FROZEN.md` for the freeze record and hash.
The v1 sections below are kept as written (only the two headings
gained a "(v1)" marker). The v1 case table is the same pass bar;
the v2 table extends it with executable checks.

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

## Eval cases (v1)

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

## Pass thresholds (v1)

- All 12 eval cases pass. No partial credit: a case passes only when every
  check inside it passes.
- The unit test suite reports its own passed and total counts. Every unit
  test must pass. The OCR test (E6) runs against the live glimmer model on
  Ollama; if Ollama is unreachable the test fails honestly, it is not
  skipped, because OCR accuracy is a measured claim of this build.
- The end-to-end demo runs on the Spark and writes its evidence files.

## What this eval does not cover (v1)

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

---

## Version 2: 100 executable cases (frozen 7 Dec 2026)

`eval/cases.py` implements the v1 cases E1-E11 as D01-D11 and extends
them to 70 dev cases (D01-D70) plus 30 holdout cases (H01-H30).
E12 (the Unslop gate) is a review gate on the README, not an
executable check, so it has no case in the 100; it is covered by the
adoption's Unslop review, not by this runner.

Run with: `python3 eval/run_eval.py`. It runs dev then holdout,
writes `eval/runs/results-<ts>.json`, and exits 0 only on 100/100.
The runner fails fast when local Ollama does not list the glimmer
model, instead of silently passing the OCR cases.

### OCR budget

At most 2 glimmer model calls per full eval run. The two fixture
pages are OCRed once, lazily, by the cache in `eval/cases.py` (one
`ocr_image` call per page) and the text is reused by D06, D40 and
D42's live leg; D41 stubs the model call entirely and tests the
`ocr_pdf` page-rendering path with a monkeypatched `ocr_image`.
No other case touches the model. OCR calls go through local Ollama
directly, exactly as the existing test/demo code does; nothing is
wrapped in resource-manager leases.

### Demo cases

Demo cases (D11, D66-D70, H30) assert only stable structural facts
about the demo evidence files: files exist, reconciliation counts
match the fixture counts, the report says balanced, the OCR report
has its structure. They do not assert model-measured numbers (OCR
accuracy, timings): the demo is regenerated fresh after the freeze
and those numbers may shift slightly.

### Case distribution

| Area | Dev | Holdout | Total |
|------|-----|---------|-------|
| csvnorm | 15 (D01, D12-D25) | 6 (H01-H06) | 21 |
| mainframe / COBOL | 10 (D02-D03, D26-D33) | 5 (H07-H11) | 15 |
| pdfparse | 8 (D04-D05, D34-D39) | 4 (H12-H15) | 12 |
| OCR | 4 (D06, D40-D42) | 0 | 4 |
| transforms | 7 (D07, D43-D48) | 3 (H16-H18) | 10 |
| vectorstore | 8 (D08, D49-D55) | 4 (H19-H22) | 12 |
| reconcile | 6 (D09, D56-D60) | 4 (H23-H26) | 10 |
| DAG / pipeline | 6 (D10, D61-D65) | 3 (H27-H29) | 9 |
| demo end-to-end | 6 (D11, D66-D70) | 1 (H30) | 7 |
| **Total** | **70** | **30** | **100** |

### Dev cases (D01-D70)

| ID | Case |
|----|------|
| D01 | Messy CSV normalisation (E1) |
| D02 | COBOL fixed-width export (E2) |
| D03 | Mock mainframe connectors (E3) |
| D04 | Text PDF parsing (E4) |
| D05 | Scanned PDF detection (E5) |
| D06 | OCR accuracy, glimmer (E6) |
| D07 | dbt-style SQL transforms (E7) |
| D08 | Chunked vector store (E8) |
| D09 | Reconciliation (E9) |
| D10 | P1 DAG end to end (E10) |
| D11 | Full pipeline demo (E11) |
| D12 | repair_header units |
| D13 | repair_headers duplicates |
| D14 | coerce_date formats |
| D15 | coerce_float variants |
| D16 | coerce_value per column |
| D17 | Synthetic CSV synonyms |
| D18 | Blank rows skipped |
| D19 | Bad date rows rejected |
| D20 | Duplicate id repeated |
| D21 | Short and extra cells |
| D22 | id_column options |
| D23 | Empty and header-only CSV |
| D24 | Fixture CSV spot values |
| D25 | Fixture CSV error detail |
| D26 | COBOL all records |
| D27 | COBOL header trailer |
| D28 | VSAM connector cycle |
| D29 | DB2 connector cycle |
| D30 | Connector interface |
| D31 | Mock honesty and fixture dir |
| D32 | DB2 fixture content |
| D33 | COBOL vs CSV balances |
| D34 | Text PDF extraction |
| D35 | Invoice line details |
| D36 | parse_invoice rejects |
| D37 | Scanned thresholds |
| D38 | Missing PDF |
| D39 | Ground truth text parses |
| D40 | OCR text parses to invoice |
| D41 | ocr_pdf renders pages |
| D42 | OCR pure helpers |
| D43 | Manifest order and applied table |
| D44 | Customers table typed |
| D45 | Invoices and lines |
| D46 | Customers enriched totals |
| D47 | Rerun after clearing applied guard |
| D48 | Transforms empty raw load |
| D49 | chunk_text units |
| D50 | add_record chunk indexes |
| D51 | Search semantics |
| D52 | record_text shapes |
| D53 | All feeds chunk count and search |
| D54 | Search by id and name |
| D55 | Embedding leg degrades |
| D56 | build_report balanced |
| D57 | build_report unbalanced variants |
| D58 | Balance mismatch fixture |
| D59 | Balance mismatch tolerance |
| D60 | Report markdown and write |
| D61 | DAG forced failure steps and resume |
| D62 | DAG clean run no retry |
| D63 | Pipeline stub full report |
| D64 | load_raw idempotent |
| D65 | Pipeline OCR mismatch flag |
| D66 | Demo evidence reconciliation counts |
| D67 | Demo evidence markdown |
| D68 | Demo evidence OCR report structure |
| D69 | Demo evidence txt |
| D70 | Demo run ledger |

### Holdout cases (H01-H30)

Holdout cases are genuinely distinct scenarios with different
synthetic inputs, generated in-memory or in tmp. They test the same
behaviours as the dev cases, not copies of them.

| ID | Case |
|----|------|
| H01 | CSV holdout synonyms |
| H02 | CSV holdout blanks and bad dates |
| H03 | CSV holdout duplicate email |
| H04 | CSV holdout currency and negative |
| H05 | CSV holdout short rows and extra |
| H06 | CSV holdout no id check and empty |
| H07 | COBOL holdout trailer mismatch |
| H08 | COBOL holdout no header blank lines |
| H09 | COBOL holdout pence edges |
| H10 | DB2 holdout synthetic rows |
| H11 | VSAM holdout synthetic file |
| H12 | PDF holdout synthetic invoice |
| H13 | PDF holdout parse rejects |
| H14 | PDF holdout missing date customer |
| H15 | PDF holdout generated PDFs |
| H16 | Transforms holdout synthetic load |
| H17 | Transforms holdout applied table |
| H18 | Transforms holdout custom dir |
| H19 | Chunk holdout boundaries |
| H20 | Search holdout synthetic store |
| H21 | add_record holdout indexes |
| H22 | Embedding holdout live and dead |
| H23 | Reconcile holdout unbalanced |
| H24 | Reconcile holdout mismatch finder |
| H25 | Reconcile holdout markdown |
| H26 | Reconcile holdout write report |
| H27 | Workflow structure |
| H28 | Pipeline holdout empty OCR |
| H29 | Pipeline holdout no invoice |
| H30 | Demo holdout evidence flags |

### Pass thresholds (v2)

- All 100 cases pass: dev 70/70, holdout 30/30. No partial credit:
  a case passes only when every check inside it passes.
- The unit test suite reports its own passed and total counts. Every
  unit test must pass.
- The end-to-end demo runs on the Spark and writes its evidence files.
- Freeze record and hash: `eval/FROZEN.md`. The v1 EVAL.md is
  archived verbatim at `eval/v1/EVAL.md`.

### What this eval does not cover (v2 additions)

- No case asserts model-measured demo numbers (OCR accuracy,
  timings); those are measured claims in the demo evidence, and the
  demo cases check structure only.
- The DAG resume step list comes back in stored (checkpoint) order,
  not workflow order; the eval asserts the same step set and count,
  not the order, after a resume.
- `parse_invoice` uses a regex over one invoice layout: the
  invoice-number pattern takes the next non-space token after the
  word INVOICE, so `INVOICE` followed on the next line by `Total:`
  parses with invoice number `Total:`. A new layout needs a new
  parser, not a tweak.
- CSV coercion runs in column order, so a short row fails on the
  first missing typed column (for example an empty signup date
  reports `unparseable date ''` before the missing balance is
  reached).
