-- Fails if v_affiliate_scorecard returns more than one row per affiliate-year.
-- The view grain is affiliate_key × tax_year (all years exposed, not latest only).
SELECT affiliate_key, tax_year, COUNT(*) AS row_count
FROM {{ ref('v_affiliate_scorecard') }}
GROUP BY affiliate_key, tax_year
HAVING COUNT(*) > 1
