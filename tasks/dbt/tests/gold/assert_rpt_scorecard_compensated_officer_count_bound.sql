-- Fails if compensated_officer_count > officer_count (logical impossibility).
SELECT ein, tax_year, officer_count, compensated_officer_count
FROM {{ ref('rpt_affiliate_scorecard') }}
WHERE compensated_officer_count > officer_count
