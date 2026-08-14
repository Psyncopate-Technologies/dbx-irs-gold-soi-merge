-- Fails if expense_ratio_percentage != expenses / revenue × 100.
SELECT ein, tax_year, expense_ratio_percentage,
       current_year_total_expenses_amount, current_year_total_revenue_amount
FROM {{ ref('rpt_affiliate_yoy_financial') }}
WHERE expense_ratio_percentage IS NOT NULL
  AND current_year_total_revenue_amount IS NOT NULL
  AND current_year_total_revenue_amount <> 0
  AND ABS(expense_ratio_percentage
          - (current_year_total_expenses_amount
             / current_year_total_revenue_amount * 100)) > 0.01
