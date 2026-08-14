-- Fails if current_year_revenues_less_expenses_amount != revenue - expenses.
SELECT ein, tax_year, current_year_total_revenue_amount,
       current_year_total_expenses_amount, current_year_revenues_less_expenses_amount
FROM {{ ref('rpt_net_revenue_dashboard') }}
WHERE current_year_revenues_less_expenses_amount IS NOT NULL
  AND ABS(current_year_revenues_less_expenses_amount
          - (COALESCE(current_year_total_revenue_amount, 0)
             - COALESCE(current_year_total_expenses_amount, 0))) > 0.01
