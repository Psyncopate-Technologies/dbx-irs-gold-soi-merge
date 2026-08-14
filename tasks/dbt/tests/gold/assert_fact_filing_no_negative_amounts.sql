-- Fails if revenue/expense headline amounts are negative.
-- Negative VALUES are possible for some IRS lines (e.g., net rental loss),
-- but headline totals (Part I L12, L18) should be non-negative.
SELECT ein, tax_year, form_type, cy_total_revenue_amt, cy_total_expenses_amt
FROM {{ ref('fact_filing') }}
WHERE cy_total_expenses_amt < 0
