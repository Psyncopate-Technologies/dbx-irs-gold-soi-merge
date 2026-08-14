-- Fails if state_affiliate_count doesn't match actual HFHI affiliate count per (year, state).
WITH expected AS (
    SELECT tax_year, affiliate_state, COUNT(*) AS expected_count
    FROM {{ ref('rpt_revenue_expense_sidebyside') }}
    WHERE is_hfhi_affiliate = TRUE
    GROUP BY tax_year, affiliate_state
)
SELECT r.tax_year, r.affiliate_state, r.state_affiliate_count, e.expected_count
FROM {{ ref('rpt_revenue_expense_sidebyside') }} r
JOIN expected e
  ON r.tax_year = e.tax_year AND r.affiliate_state = e.affiliate_state
WHERE r.is_hfhi_affiliate = TRUE
  AND r.state_affiliate_count <> e.expected_count
GROUP BY r.tax_year, r.affiliate_state, r.state_affiliate_count, e.expected_count
