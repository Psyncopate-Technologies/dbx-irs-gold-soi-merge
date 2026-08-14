-- v_total_expense_dashboard — BI binding view (pass-through)
-- ----------------------------------------------------------------------------
-- Pass-through view over rpt_total_expense_dashboard. Returns all years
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
    ,current_year_total_expenses_amount
    ,total_functional_expenses_total_amount
    ,total_functional_expenses_program_amount
    ,total_functional_expenses_management_general_amount
    ,total_functional_expenses_fundraising_amount
    ,expense_composition_quality
    ,program_expense_percentage
    ,management_general_expense_percentage
    ,fundraising_expense_percentage
    ,prior_year_total_expenses_amount
    ,yoy_expense_change_amount
    ,yoy_expense_change_percentage
    ,expense_rank_year
    ,expense_rank_year_state
    ,is_latest_year_indicator
    ,is_global_latest_year_indicator
    ,in_5yr_window_indicator
FROM {{ ref('rpt_total_expense_dashboard') }}
