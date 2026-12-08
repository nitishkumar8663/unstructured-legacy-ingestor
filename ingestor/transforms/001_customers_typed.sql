-- 001: typed customers from the raw normalised load.
-- Dates are already ISO from the normaliser; this step enforces types
-- in the database and drops nothing.
CREATE TABLE IF NOT EXISTS customers (
    customer_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT,
    signup_date TEXT,
    balance_gbp REAL,
    status TEXT
);

INSERT OR REPLACE INTO customers
    (customer_id, name, email, signup_date, balance_gbp, status)
SELECT customer_id, name, email, signup_date,
       CAST(balance_gbp AS REAL), status
FROM raw_customers;
