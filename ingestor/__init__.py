"""Unstructured legacy ingestor: OCR, PDF parsing, messy CSV normalisation,
mock mainframe connectors, dbt-style SQL transforms, a chunked vector
store, reconciliation, and a P1 DAG pipeline.

New in this project: the OCR leg, the PDF parser, the CSV normaliser,
the mock mainframe connectors, the SQL transforms, the vector store,
and the reconciliation report. Reused: agentic P1's durable DAG engine
for orchestration, and the Qwen-Image OCR verify-and-retry pattern for
measuring OCR accuracy.
"""
