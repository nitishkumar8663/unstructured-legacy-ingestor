"""Reconciliation: source vs target row counts, and the mismatch list.

This is the deliverable that matters. Every source row is accounted
for: loaded, rejected with a reason, or listed as a mismatch. Nothing
is silently dropped.
"""
import json
import os


def build_report(counts, mismatches):
    """counts: dict of source and target counts per feed, plus
    csv_rejected for rows the normaliser rejected with a reason.
    mismatches: list of dicts with source, key, detail.
    Balanced means every source row is accounted for: loaded, or
    rejected with a reason. It does not mean zero mismatches.
    Returns the report dict."""
    balanced = (
        counts.get("csv_source")
        == counts.get("csv_target", 0) + counts.get("csv_rejected", 0)
        and counts.get("cobol_source") == counts.get("cobol_target")
        and counts.get("db2_source") == counts.get("db2_target")
        and counts.get("pdf_lines_source") == counts.get("pdf_lines_target"))
    return {"counts": counts, "mismatches": mismatches,
            "mismatch_count": len(mismatches),
            "balanced": balanced}


def find_balance_mismatches(csv_records, cobol_records):
    """Compare balances for customer ids present in both feeds."""
    csv_bal = {r["customer_id"]: r["balance_gbp"] for r in csv_records}
    mismatches = []
    for row in cobol_records:
        cid = row["customer_id"]
        if cid in csv_bal and abs(float(csv_bal[cid]) - float(row["balance_gbp"])) > 0.005:
            mismatches.append({
                "source": "cobol-vs-csv",
                "key": cid,
                "detail": "balance differs: CSV %.2f vs COBOL %.2f"
                          % (float(csv_bal[cid]), float(row["balance_gbp"])),
            })
    return mismatches


def report_markdown(report):
    lines = ["# Reconciliation report", ""]
    lines.append("## Row counts")
    lines.append("")
    lines.append("| Feed | Source | Target |")
    lines.append("|------|--------|--------|")
    for src, tgt in (("csv", "csv"), ("cobol", "cobol"),
                     ("db2", "db2"), ("pdf_lines", "pdf_lines")):
        lines.append("| %s | %s | %s |" % (
            src, report["counts"].get(src + "_source"),
            report["counts"].get(tgt + "_target")))
    lines.append("")
    lines.append("Balanced: %s" % ("yes" if report["balanced"] else "no"))
    lines.append("CSV rejected with a reason: %s"
                 % report["counts"].get("csv_rejected"))
    lines.append("")
    lines.append("## Mismatches (%d)" % report["mismatch_count"])
    lines.append("")
    for m in report["mismatches"]:
        lines.append("- [%s] %s: %s" % (m["source"], m["key"], m["detail"]))
    if not report["mismatches"]:
        lines.append("None.")
    return "\n".join(lines) + "\n"


def write_report(report, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "reconciliation.json"), "w") as fh:
        json.dump(report, fh, indent=2)
    with open(os.path.join(out_dir, "reconciliation.md"), "w") as fh:
        fh.write(report_markdown(report))
    return os.path.join(out_dir, "reconciliation.md")
