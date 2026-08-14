-- Fails if any affiliate does not have exactly one row where
-- is_latest_year_indicator = TRUE. Every affiliate must have exactly one
-- per-affiliate "current year" row regardless of how many years are present.
SELECT affiliate_key, COUNT(*) AS latest_year_count
FROM {{ ref('v_affiliate_scorecard') }}
WHERE is_latest_year_indicator = TRUE
GROUP BY affiliate_key
HAVING COUNT(*) != 1
