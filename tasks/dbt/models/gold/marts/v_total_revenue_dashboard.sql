-- v_total_revenue_dashboard — BI binding view
-- ----------------------------------------------------------------------------
-- Pass-through view over rpt_total_revenue_dashboard. Returns all years
-- (no latest-year filter) so dashboards can render trend visualizations.
-- The BI binding contract — Databricks Dashboards point at this, not at rpt_*.
-- Refactor rpt_* freely without breaking dashboards as long as v_* shape holds.
-- ============================================================================

SELECT 
    affiliate_key
    ,ein
    ,hfhi_partner_id
    ,hfhi_account_name
    ,affiliate_name
    ,affiliate_state
    ,is_hfhi_affiliate
    ,form_type
    ,tax_year
    ,current_year_total_revenue_amount
    ,total_contributions_amount
    ,total_program_service_revenue_amount
    ,government_grants_amount
    ,investment_income_amount
    ,prior_year_total_revenue_amount
    ,yoy_revenue_change_amount
    ,yoy_revenue_change_percentage
    ,revenue_rank_year
    ,revenue_rank_year_state
    ,is_latest_year_indicator
    ,is_global_latest_year_indicator
    ,in_5yr_window_indicator
FROM {{ ref('rpt_total_revenue_dashboard') }}