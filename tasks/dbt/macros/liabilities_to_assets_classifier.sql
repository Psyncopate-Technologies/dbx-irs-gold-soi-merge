-- ============================================================================
-- liabilities_to_assets_classifier macro
-- ----------------------------------------------------------------------------
-- Categorical bucket for Liabilities-to-Assets Ratio (total liabilities ÷
-- total assets). Operates on a pre-computed ratio column from fact_filing
-- (column `liabilities_to_assets_ratio`, decimal 0-1+) rather than recomputing.
--
-- Thresholds (confirmed by Melissa, May 2026):
--   'Low'      — ratio < 0.30 (under-leveraged; lots of asset cushion)
--   'Moderate' — 0.30 <= ratio < 0.60 (healthy leverage band)
--   'High'     — 0.60 <= ratio < 1.00 (heavy debt load, still solvent)
--   'Critical' — ratio >= 1.00 (insolvent — liabilities exceed assets)
--   'Unknown'  — ratio is NULL (denominator zero or balance-sheet missing)
--
-- Used by rpt_affiliate_scorecard for both single-year and 3-year-average
-- classifications. Form-agnostic — fact_filing has already resolved 990 vs
-- 990-EZ via its CASE expression on the ratio.
-- ============================================================================

{% macro liabilities_to_assets_classifier(ratio_col) %}
CASE
    WHEN {{ ratio_col }} IS NULL THEN 'Unknown'
    WHEN {{ ratio_col }} > 1.00 THEN 'Critical'
    WHEN {{ ratio_col }} > 0.60 THEN 'High'
    WHEN {{ ratio_col }} >= 0.30 THEN 'Moderate/Healthy'
    ELSE 'Low'
END
{% endmacro %}