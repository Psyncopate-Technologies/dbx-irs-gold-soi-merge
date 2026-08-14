-- Fails if in_5yr_window_indicator inconsistent with tax_year >= (max - 4).
WITH max_year AS (
    SELECT MAX(tax_year) AS max_ty FROM {{ ref('fact_filing') }}
)
SELECT s.ein, s.tax_year, s.in_5yr_window_indicator, m.max_ty
FROM {{ ref('rpt_affiliate_scorecard') }} s
CROSS JOIN max_year m
WHERE (s.in_5yr_window_indicator = TRUE  AND s.tax_year <  m.max_ty - 4)
   OR (s.in_5yr_window_indicator = FALSE AND s.tax_year >= m.max_ty - 4)
   OR  s.in_5yr_window_indicator IS NULL
