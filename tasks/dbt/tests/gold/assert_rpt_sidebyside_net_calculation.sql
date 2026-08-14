-- Fails if net_revenue_amount != current_year_total_revenue_amount - current_year_total_expenses_amount.
SELECT ein, tax_year, net_revenue_amount,
       current_year_total_revenue_amount, current_year_total_expenses_amount
FROM {{ ref('rpt_revenue_expense_sidebyside') }}
WHERE net_revenue_amount IS NOT NULL
  AND ABS(net_revenue_amount
          - (COALESCE(current_year_total_revenue_amount, 0)
             - COALESCE(current_year_total_expenses_amount, 0))) > 0.01
