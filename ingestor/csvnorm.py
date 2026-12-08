"""Messy CSV normaliser: header repair, schema inference, type coercion.

Takes a CSV as it arrives from a legacy export (mixed-case headers with
spaces, duplicate columns, synonym headers, dates in several formats,
amounts with currency symbols and thousand separators, blank rows, bad
values) and returns typed records plus a list of every rejected row
with its reason. Nothing is silently dropped: blank rows are counted
as skipped, bad rows as errors.
"""
import csv
import re
from datetime import datetime

DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%Y.%m.%d")

ALIASES = {
    "cust_id": "customer_id",
    "customer_name": "name",
    "signup_date": "signup_date",
    "balance_gbp": "balance_gbp",
    "balance": "balance_gbp",
    "email": "email",
    "status": "status",
    "name": "name",
    "customer_id": "customer_id",
}


def repair_header(raw_name):
    """Normalise one header cell: strip, lowercase, non-alphanumerics
    to underscores, collapse repeats, apply the alias map."""
    name = raw_name.strip().lower()
    name = re.sub(r"[^a-z0-9]+", "_", name).strip("_")
    name = re.sub(r"_+", "_", name)
    return ALIASES.get(name, name)


def repair_headers(raw_headers):
    """Repair a header row. Duplicate columns after repair keep the
    first occurrence; later duplicates are dropped and reported."""
    columns = []
    dropped = []
    seen = set()
    for raw in raw_headers:
        fixed = repair_header(raw)
        if fixed in seen:
            dropped.append(raw)
            continue
        seen.add(fixed)
        columns.append(fixed)
    return columns, dropped


def coerce_date(value):
    value = value.strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt).date().isoformat()
        except ValueError:
            continue
    raise ValueError("unparseable date %r" % value)


def coerce_float(value):
    cleaned = value.strip()
    cleaned = re.sub(r"(?i)\b(gbp|usd|eur)\b", "", cleaned)
    cleaned = cleaned.replace("\u00a3", "").replace("$", "").replace(",", "")
    cleaned = cleaned.strip()
    return float(cleaned)


def coerce_value(column, value):
    """Coerce one cell to its typed value. Raises ValueError on failure."""
    value = value.strip()
    if column == "signup_date":
        return coerce_date(value)
    if column == "balance_gbp":
        return coerce_float(value)
    if column == "status":
        return value.lower()
    return value


def normalise_csv(path, id_column="customer_id"):
    """Normalise a messy CSV file.

    Returns a dict: columns, dropped_columns, records (typed dicts),
    errors (one per rejected data row, with row number and reason),
    skipped_blank (count of blank rows skipped).
    """
    with open(path, newline="") as fh:
        rows = list(csv.reader(fh))
    if not rows:
        return {"columns": [], "dropped_columns": [], "records": [],
                "errors": [], "skipped_blank": 0}
    columns, dropped = repair_headers(rows[0])
    records, errors = [], []
    seen_ids = set()
    skipped_blank = 0
    for line_no, row in enumerate(rows[1:], start=2):
        if not row or all(not c.strip() for c in row):
            skipped_blank += 1
            continue
        cells = dict(zip(columns, row))
        try:
            record = {col: coerce_value(col, cells.get(col, ""))
                      for col in columns}
        except ValueError as exc:
            errors.append({"row": line_no, "reason": str(exc),
                           "raw": row})
            continue
        if id_column and id_column in record:
            if record[id_column] in seen_ids:
                errors.append({"row": line_no,
                               "reason": "duplicate %s %s" % (
                                   id_column, record[id_column]),
                               "raw": row})
                continue
            seen_ids.add(record[id_column])
        records.append(record)
    return {"columns": columns, "dropped_columns": dropped,
            "records": records, "errors": errors,
            "skipped_blank": skipped_blank}
