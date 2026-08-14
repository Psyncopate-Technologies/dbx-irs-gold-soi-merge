-- Fails if is_top_decile_revenue_indicator TRUE for an unreasonable proportion
-- of affiliates within a tax_year. Expect roughly 10% (NTILE(10) = 1).
-- Allows 5-15% range to account for small-N tax_years and NULL revenue.
WITH yearly AS (
    SELECT
        tax_year,
        COUNT(*)                                         AS total_rows,
        SUM(CAST(is_top_decile_revenue_indicator AS INT)) AS top_count
    FROM {{ ref('rpt_affiliate_scorecard') }}
    GROUP BY tax_year
)
SELECT tax_year, total_rows, top_count,
       ROUND(top_count * 1.0 / total_rows, 4) AS top_pct
FROM yearly
WHERE total_rows >= 20
  AND (top_count * 1.0 / total_rows < 0.05
       OR top_count * 1.0 / total_rows > 0.15)
