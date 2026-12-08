#!/usr/bin/env python3
"""Generate the synthetic fixture set for the Unstructured Legacy Ingestor.

Everything here is invented for this build. There is no real customer
data, no real mainframe, and no real legacy system behind any fixture.
Run from the project directory: python3 fixtures/generate_fixtures.py
"""
import csv
import json
import os

from PIL import Image, ImageDraw, ImageFont
from reportlab.lib.pagesizes import A4
from reportlab.pdfgen import canvas

HERE = os.path.dirname(os.path.abspath(__file__))

INVOICE_NUMBER = "INV-2021-0847"
INVOICE_DATE = "2021-11-18"
INVOICE_CUSTOMER = "CUS-002 Bob Carter"
INVOICE_LINES = [
    ("Widget A", 4, 120.00, 480.00),
    ("Widget B", 2, 210.00, 420.00),
    ("Service fee", 1, 347.50, 347.50),
]
INVOICE_TOTAL = 1247.50

STATEMENT = {
    "account": "40015287",
    "date": "2021-11-30",
    "opening": "1000.00",
    "closing": "1247.50",
    "reference": "PAY-9917",
    "payment": "247.50",
}

CSV_ROWS = [
    ("CUS-001", "Alice Merchant", "alice@example.com", "2021-03-15", "1250.00", "active"),
    ("CUS-002", "Bob Carter", "bob@example.com", "15/04/2021", "845.50", "Active"),
    ("CUS-003", "Carol Danvers", "carol@example.com", "2021.05.20", "2300.75", "ACTIVE"),
    ("CUS-004", "David Okafor", "david@example.com", "2021-06-01", "412.00", "overdue"),
    ("CUS-005", "Eve Novak", "eve@example.com", "07/07/2021", "0.00", "closed"),
    ("CUS-006", "Frank Doyle", "frank@example.com", "2021-08-12", "1099.99", "active"),
    ("CUS-007", "Grace Liu", "grace@example.com", "2021-09-30", "75.25", "active"),
    ("CUS-008", "Henry Marsh", "henry@example.com", "10/10/2021", "640.00", "active"),
    ("CUS-009", "Ivy Chen", "ivy@example.com", "2021-11-05", "3410.10", "overdue"),
    ("CUS-010", "Jack Reilly", "jack@example.com", "2021-12-01", "920.00", "active"),
    ("CUS-011", "Kim Osei", "kim@example.com", "2021-12-03", "not-a-number", "active"),
    ("CUS-004", "David Okafor", "david@example.com", "2021-06-01", "412.00", "overdue"),
]

# COBOL detail records: id, name, balance in GBP, status, signup YYYYMMDD.
# CUS-004 deliberately differs from the CSV (421.00 vs 412.00): the
# reconciliation report must catch it.
COBOL_ROWS = [
    ("CUS-001", "Alice Merchant", 1250.00, "ACTIVE", "20210315"),
    ("CUS-002", "Bob Carter", 845.50, "ACTIVE", "20210415"),
    ("CUS-003", "Carol Danvers", 2300.75, "ACTIVE", "20210520"),
    ("CUS-004", "David Okafor", 421.00, "OVERDUE", "20210601"),
    ("CUS-005", "Eve Novak", 0.00, "CLOSED", "20210707"),
    ("CUS-006", "Frank Doyle", 1099.99, "ACTIVE", "20210812"),
    ("CUS-007", "Grace Liu", 75.25, "ACTIVE", "20210930"),
    ("CUS-008", "Henry Marsh", 640.00, "ACTIVE", "20211010"),
]

DB2_ROWS = [
    {"customer_id": "CUS-001", "name": "Alice Merchant", "balance_gbp": 1250.00, "status": "active", "signup_date": "2021-03-15"},
    {"customer_id": "CUS-003", "name": "Carol Danvers", "balance_gbp": 2300.75, "status": "active", "signup_date": "2021-05-20"},
    {"customer_id": "CUS-005", "name": "Eve Novak", "balance_gbp": 0.00, "status": "closed", "signup_date": "2021-07-07"},
    {"customer_id": "CUS-007", "name": "Grace Liu", "balance_gbp": 75.25, "status": "active", "signup_date": "2021-09-30"},
    {"customer_id": "CUS-009", "name": "Ivy Chen", "balance_gbp": 3410.10, "status": "overdue", "signup_date": "2021-11-05"},
]


def font(size):
    for path in ("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
                 "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"):
        try:
            return ImageFont.truetype(path, size)
        except OSError:
            continue
    return ImageFont.load_default()


def render_page(lines, out_path, title_size=44, body_size=34):
    img = Image.new("RGB", (1654, 2339), "white")
    draw = ImageDraw.Draw(img)
    y = 140
    for i, line in enumerate(lines):
        f = font(title_size if i == 0 else body_size)
        draw.text((120, y), line, fill="black", font=f)
        y += 96 if i == 0 else 72
    img.save(out_path)
    return out_path


def invoice_lines():
    lines = [
        "INVOICE " + INVOICE_NUMBER,
        "Date: " + INVOICE_DATE,
        "Customer: " + INVOICE_CUSTOMER,
        "",
    ]
    for desc, qty, unit, amount in INVOICE_LINES:
        lines.append("%s  Qty %d  Unit %.2f  Amount %.2f" % (desc, qty, unit, amount))
    lines.append("")
    lines.append("Total: %.2f" % INVOICE_TOTAL)
    return lines


def statement_lines():
    s = STATEMENT
    return [
        "BANK STATEMENT",
        "Account: " + s["account"],
        "Statement date: " + s["date"],
        "Opening balance: " + s["opening"],
        "Closing balance: " + s["closing"],
        "Payment reference: " + s["reference"],
        "Payment amount: " + s["payment"],
    ]


def write_csv():
    path = os.path.join(HERE, "customers_messy.csv")
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["Cust ID", "Customer Name ", "EMAIL", "signup DATE",
                    "Balance (GBP)", "STATUS", "Balance (GBP)"])
        for row in CSV_ROWS:
            # Messy amounts: pound signs and thousand separators on some rows.
            amount = row[4]
            if row[0] in ("CUS-001", "CUS-003", "CUS-006", "CUS-009"):
                amount = "GBP " + "{:,.2f}".format(float(amount))
            w.writerow(list(row[:4]) + [amount, row[5], amount])
        w.writerow([])  # blank row: skipped, not an error
    return path


def write_cobol():
    path = os.path.join(HERE, "cobol_export.txt")
    lines = []
    lines.append("%-3s%-20s%8s" % ("HDR", "LEGACY-CUST-SYS", "20211130"))
    for cid, name, bal, status, date in COBOL_ROWS:
        cents = int(round(bal * 100))
        lines.append("%-10s%-20s%09d%-8s%8s" % (cid, name, cents, status, date))
    lines.append("%-3s%08d" % ("TRL", len(COBOL_ROWS)))
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    return path


def write_db2():
    path = os.path.join(HERE, "mainframe_customers.json")
    with open(path, "w") as fh:
        json.dump(DB2_ROWS, fh, indent=2)
    return path


def write_text_pdf():
    path = os.path.join(HERE, "invoice_text.pdf")
    c = canvas.Canvas(path, pagesize=A4)
    y = 780
    for line in invoice_lines():
        c.drawString(72, y, line)
        y -= 28
    c.save()
    return path


def write_scanned_pdf(png_path):
    path = os.path.join(HERE, "scanned_invoice.pdf")
    c = canvas.Canvas(path, pagesize=A4)
    c.drawImage(png_path, 0, 0, width=A4[0], height=A4[1])
    c.save()
    return path


def write_ground_truth():
    with open(os.path.join(HERE, "scanned_invoice_ground_truth.txt"), "w") as fh:
        fh.write("\n".join(invoice_lines()) + "\n")
    with open(os.path.join(HERE, "statement_ground_truth.txt"), "w") as fh:
        fh.write("\n".join(statement_lines()) + "\n")


def main():
    write_csv()
    write_cobol()
    write_db2()
    write_text_pdf()
    png = render_page(invoice_lines(), os.path.join(HERE, "invoice_scan.png"))
    render_page(statement_lines(), os.path.join(HERE, "statement_scan.png"))
    write_scanned_pdf(png)
    write_ground_truth()
    print("fixtures written to", HERE)


if __name__ == "__main__":
    main()
