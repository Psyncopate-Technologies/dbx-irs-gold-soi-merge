-- Fails if program_expense_ratio is populated when cy_total_expenses_amt = 0.
-- The CASE expression uses > 0 guard on the denominator; a non-NULL ratio
-- when expenses are zero indicates the guard is broken.
SELECT ein, tax_year, form_type, cy_total_expenses_amt, program_expense_ratio
FROM {{ ref('fact_filing') }}
WHERE (cy_total_expenses_amt = 0 OR cy_total_expenses_amt IS NULL)
  AND program_expense_ratio IS NOT NULL
