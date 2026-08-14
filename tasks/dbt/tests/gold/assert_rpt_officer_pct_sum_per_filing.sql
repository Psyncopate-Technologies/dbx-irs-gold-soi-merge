-- Fails if sum of officer share percentages per filing != ~100 (±1pp tolerance).
WITH per_filing AS (
    SELECT
        ein, tax_year, form_type,
        SUM(COALESCE(pct_of_filing_officer_compensation_percentage, 0)) AS pct_sum,
        COUNT(*) AS officer_rows
    FROM {{ ref('rpt_officer_detail') }}
    GROUP BY ein, tax_year, form_type
)
SELECT *
FROM per_filing
WHERE pct_sum > 0
  AND ABS(pct_sum - 100.0) > 1.0
