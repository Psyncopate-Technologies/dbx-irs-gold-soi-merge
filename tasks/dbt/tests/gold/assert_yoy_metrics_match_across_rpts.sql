-- ============================================================================
-- Cross-rpt consistency test: YoY financial metrics must match between
-- rpt_affiliate_yoy_financial and rpt_affiliate_scorecard.
--
-- Both rpt_* compute YoY metrics INDEPENDENTLY from fact_filing per Pattern B.
-- They MUST produce identical values for the same (ein × tax_year × form_type).
-- If this test fails, one rpt_*'s LAG/YoY logic was updated without updating
-- the parallel logic in the other rpt_*.
--
-- Compares 5 YoY % columns:
--   revenue_yoy_change_percentage
--   expense_yoy_change_percentage
--   net_yoy_change_percentage
--   total_assets_yoy_change_percentage
--   net_assets_yoy_change_percentage
-- ============================================================================

WITH joined AS (
    SELECT
        y.ein,
        y.tax_year,
        y.form_type,
        y.revenue_yoy_change_percentage          AS yoy_revenue,
        s.revenue_yoy_change_percentage          AS scorecard_revenue,
        y.expense_yoy_change_percentage          AS yoy_expense,
        s.expense_yoy_change_percentage          AS scorecard_expense,
        y.net_yoy_change_percentage              AS yoy_net,
        s.net_yoy_change_percentage              AS scorecard_net,
        y.total_assets_yoy_change_percentage     AS yoy_total_assets,
        s.total_assets_yoy_change_percentage     AS scorecard_total_assets,
        y.net_assets_yoy_change_percentage       AS yoy_net_assets,
        s.net_assets_yoy_change_percentage       AS scorecard_net_assets
    FROM {{ ref('rpt_affiliate_yoy_financial') }} y
    JOIN {{ ref('rpt_affiliate_scorecard') }} s
      ON y.ein = s.ein
     AND y.tax_year = s.tax_year
     AND y.form_type = s.form_type
)
SELECT *
FROM joined
WHERE
    -- NULL-safe comparison using a sentinel that can't appear in legit data
       COALESCE(ROUND(yoy_revenue, 6),       -999999) <> COALESCE(ROUND(scorecard_revenue, 6),       -999999)
    OR COALESCE(ROUND(yoy_expense, 6),       -999999) <> COALESCE(ROUND(scorecard_expense, 6),       -999999)
    OR COALESCE(ROUND(yoy_net, 6),           -999999) <> COALESCE(ROUND(scorecard_net, 6),           -999999)
    OR COALESCE(ROUND(yoy_total_assets, 6),  -999999) <> COALESCE(ROUND(scorecard_total_assets, 6),  -999999)
    OR COALESCE(ROUND(yoy_net_assets, 6),    -999999) <> COALESCE(ROUND(scorecard_net_assets, 6),    -999999)
