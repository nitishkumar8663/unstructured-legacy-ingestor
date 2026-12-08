"""PDF parsing: text extraction and unstructured layout to structured
records.

Text PDFs are read with pypdf (pip-installed at build time), with
pdftotext as the fallback. A PDF with no usable text layer is classified
as scanned and routed to the OCR leg instead.
"""
import re
import subprocess

try:
    from pypdf import PdfReader
except ImportError:  # pragma: no cover
    PdfReader = None

INVOICE_NUMBER_RE = re.compile(r"INVOICE\s+(\S+)")
DATE_RE = re.compile(r"Date:\s*(\d{4}-\d{2}-\d{2})")
CUSTOMER_RE = re.compile(r"Customer:\s*(.+?)\s*$", re.MULTILINE)
LINE_RE = re.compile(
    r"^(.+?)\s+Qty\s+(\d+)\s+Unit\s+([\d.]+)\s+Amount\s+([\d.]+)\s*$",
    re.MULTILINE)
TOTAL_RE = re.compile(r"Total:\s*([\d.]+)")


def extract_text(pdf_path):
    """Return the extractable text of a PDF, or an empty string when the
    PDF has no text layer (a scanned PDF)."""
    text = ""
    if PdfReader is not None:
        try:
            reader = PdfReader(str(pdf_path))
            text = "\n".join((p.extract_text() or "") for p in reader.pages)
        except Exception:
            text = ""
    if not text.strip():
        try:
            out = subprocess.run(["pdftotext", str(pdf_path), "-"],
                                 capture_output=True, text=True, timeout=60)
            text = out.stdout or ""
        except Exception:
            text = ""
    return text


def page_count(pdf_path):
    if PdfReader is not None:
        try:
            return len(PdfReader(str(pdf_path)).pages)
        except Exception:
            return 0
    return 0


def is_scanned(pdf_path, min_words=5):
    """True when a PDF has no usable text layer and needs the OCR leg."""
    return len(extract_text(pdf_path).split()) < min_words


def parse_invoice(text):
    """Parse invoice text into a structured record. Returns None when
    the text is not an invoice."""
    number = INVOICE_NUMBER_RE.search(text)
    date = DATE_RE.search(text)
    customer = CUSTOMER_RE.search(text)
    total = TOTAL_RE.search(text)
    if not number or not total:
        return None
    lines = []
    for desc, qty, unit, amount in LINE_RE.findall(text):
        lines.append({
            "description": desc.strip(),
            "quantity": int(qty),
            "unit_price": float(unit),
            "amount": float(amount),
        })
    return {
        "invoice_number": number.group(1),
        "invoice_date": date.group(1) if date else None,
        "customer": customer.group(1).strip() if customer else None,
        "lines": lines,
        "total": float(total.group(1)),
    }
