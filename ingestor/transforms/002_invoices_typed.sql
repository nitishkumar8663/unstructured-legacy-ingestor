-- 002: typed invoices and invoice lines from the raw parsed load.
CREATE TABLE IF NOT EXISTS invoices (
    invoice_number TEXT PRIMARY KEY,
    invoice_date TEXT,
    customer TEXT,
    total REAL
);

CREATE TABLE IF NOT EXISTS invoice_lines (
    invoice_number TEXT,
    description TEXT,
    quantity INTEGER,
    unit_price REAL,
    amount REAL
);

INSERT OR REPLACE INTO invoices
    (invoice_number, invoice_date, customer, total)
SELECT invoice_number, invoice_date, customer, CAST(total AS REAL)
FROM raw_invoices;

INSERT INTO invoice_lines
    (invoice_number, description, quantity, unit_price, amount)
SELECT invoice_number, description, CAST(quantity AS INTEGER),
       CAST(unit_price AS REAL), CAST(amount AS REAL)
FROM raw_invoice_lines
WHERE invoice_number NOT IN (SELECT invoice_number FROM invoice_lines);
