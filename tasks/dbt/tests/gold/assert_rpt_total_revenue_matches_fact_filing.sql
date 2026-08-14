-- Fails if rpt_total_revenue_dashboard's current_year_total_revenue_amount
-- does not match fact_filing.total_revenue_amt for the same row. Catches
-- inadvertent transformations / filters in the rpt layer.
SELECT
    f.ein, f.tax_year, f.form_type,
    f.cy_total_revenue_amt                    AS fact_revenue,
    r.current_year_total_revenue_amount       AS rpt_revenue
FROM {{ ref('fact_filing') }} f
JOIN {{ ref('rpt_total_revenue_dashboard') }} r
  ON f.ein = r.ein
 AND f.tax_year = r.tax_year
 AND f.form_type = r.form_type
WHERE COALESCE(f.cy_total_revenue_amt, 0)
   <> COALESCE(r.current_year_total_revenue_amount, 0)
