-- 003: enriched customers with their invoiced totals.
CREATE TABLE IF NOT EXISTS customers_enriched AS
SELECT c.customer_id, c.name, c.email, c.signup_date,
       c.balance_gbp, c.status,
       COALESCE(SUM(l.amount), 0.0) AS invoiced_total
FROM customers c
LEFT JOIN invoices i
  ON i.customer LIKE '%' || c.customer_id || '%'
LEFT JOIN invoice_lines l
  ON l.invoice_number = i.invoice_number
GROUP BY c.customer_id, c.name, c.email, c.signup_date,
         c.balance_gbp, c.status;
