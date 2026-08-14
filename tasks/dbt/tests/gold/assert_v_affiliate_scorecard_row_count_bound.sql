-- Fails if v_affiliate_scorecard row count exceeds reasonable upper bound.
-- All years are now exposed; bound is ≈ 1 000 affiliates × 15 years of filings.
SELECT COUNT(*) AS row_count
FROM {{ ref('v_affiliate_scorecard') }}
HAVING COUNT(*) > 15000
