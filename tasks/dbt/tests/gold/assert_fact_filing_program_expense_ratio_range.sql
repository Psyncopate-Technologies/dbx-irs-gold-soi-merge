{{ config(severity='warn') }}
-- Fails if program_expense_ratio is outside [0, 1] for any filing.
-- Values > 1 indicate program expenses exceed total expenses (IRS data anomaly).
-- NULL is valid when cy_total_expenses_amt = 0 or source field is missing.
SELECT ein, tax_year, form_type, program_expense_ratio
FROM {{ ref('fact_filing') }}
WHERE program_expense_ratio IS NOT NULL
  AND (program_expense_ratio < 0 OR program_expense_ratio > 1)
