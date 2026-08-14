-- Fails if cy_revenues_less_expenses_amt != cy_total_revenue_amt - cy_total_expenses_amt
-- (Part I L19 = L12 - L18, with $1 tolerance).
SELECT ein, tax_year, form_type,
       cy_revenues_less_expenses_amt,
       (COALESCE(cy_total_revenue_amt, 0) - COALESCE(cy_total_expenses_amt, 0)) AS expected
FROM {{ ref('fact_filing') }}
WHERE cy_revenues_less_expenses_amt IS NOT NULL
  AND ABS(cy_revenues_less_expenses_amt
          - (COALESCE(cy_total_revenue_amt, 0) - COALESCE(cy_total_expenses_amt, 0))) > 1.00
