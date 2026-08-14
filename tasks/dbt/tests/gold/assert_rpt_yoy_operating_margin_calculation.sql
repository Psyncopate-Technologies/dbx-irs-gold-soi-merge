-- Fails if operating_margin_percentage != net / revenue × 100.
SELECT ein, tax_year, operating_margin_percentage,
       current_year_revenues_less_expenses_amount, current_year_total_revenue_amount
FROM {{ ref('rpt_affiliate_yoy_financial') }}
WHERE operating_margin_percentage IS NOT NULL
  AND current_year_total_revenue_amount IS NOT NULL
  AND current_year_total_revenue_amount <> 0
  AND ABS(operating_margin_percentage
          - (current_year_revenues_less_expenses_amount
             / current_year_total_revenue_amount * 100)) > 0.01
