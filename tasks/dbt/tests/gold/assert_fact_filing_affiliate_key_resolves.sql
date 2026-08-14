-- Fails if any fact_filing row did not resolve a dim_affiliate match
-- (orphan fact — every fact must have a dimension partner).
SELECT f.ein, f.tax_year, f.form_type
FROM {{ ref('fact_filing') }} f
LEFT JOIN {{ ref('dim_affiliate') }} d
       ON f.affiliate_key = d.affiliate_key
WHERE d.affiliate_key IS NULL
