-- ============================================================================
-- program_expense_classifier macro
-- ----------------------------------------------------------------------------
-- Categorical bucket for Program Expense Ratio (program service expenses ÷
-- total expenses). Operates on a pre-computed ratio column from fact_filing
-- (column `program_expense_ratio`, decimal 0-1+) rather than recomputing.
--
-- Thresholds (confirmed by Melissa, May 2026):
--   'Excellent'         — ratio >= 0.85 (85% or more goes to mission)
--   'Good'              — 0.65 >= ratio < 0.85 (65-84%)
--   'Needs Improvement' — ratio < 0.65 (less than 65%)
--   'Unknown'           — ratio is NULL (denominator zero or 990-EZ row
--                         without Part III L32 data)
--
-- Used by rpt_affiliate_scorecard for both single-year and 3-year-average
-- classifications. The macro is intentionally form-agnostic — fact_filing
-- has already resolved 990 vs 990-EZ via its CASE expression on the ratio.
-- ============================================================================

{% macro program_expense_classifier(ratio_col) %}
CASE
    WHEN {{ ratio_col }} IS NULL THEN 'Unknown'
    WHEN {{ ratio_col }} >= 0.85 THEN 'Excellent'
    WHEN {{ ratio_col }} >= 0.65 THEN 'Good'
    ELSE 'Needs Improvement'
END
{% endmacro %}
