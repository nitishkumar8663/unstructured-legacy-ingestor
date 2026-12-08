# Reconciliation report

## Row counts

| Feed | Source | Target |
|------|--------|--------|
| csv | 12 | 10 |
| cobol | 8 | 8 |
| db2 | 5 | 5 |
| pdf_lines | 3 | 3 |

Balanced: yes
CSV rejected with a reason: 2

## Mismatches (3)

- [csv] row 12: could not convert string to float: 'not-a-number'
- [csv] row 13: duplicate customer_id CUS-004
- [cobol-vs-csv] CUS-004: balance differs: CSV 412.00 vs COBOL 421.00
