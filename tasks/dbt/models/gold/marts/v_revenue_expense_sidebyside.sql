-- v_revenue_expense_sidebyside — BI binding view (pass-through)
-- ----------------------------------------------------------------------------
-- Pass-through view over rpt_revenue_expense_sidebyside. Returns all years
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
    ,contributions_and_grants_amount
    ,ABS(program_service_revenue_amount)    AS program_service_revenue_amount
    ,program_service_revenue_amount < 0     AS is_program_service_revenue_negative
    ,ABS(investment_income_amount)          AS investment_income_amount
    ,investment_income_amount < 0           AS is_investment_income_negative
    ,other_revenue_amount
    ,is_other_revenue_negative
    ,current_year_total_revenue_amount
    ,grants_paid_amount
    ,benefits_to_members_amount
    ,salaries_and_benefits_amount
    ,professional_fundraising_fees_amount
    ,total_fundraising_expense_amount
    ,other_expenses_amount
    ,current_year_total_expenses_amount
    ,net_revenue_amount
    ,operating_margin_percentage
    ,state_affiliate_count
    ,state_avg_total_revenue_amount
    ,state_median_total_revenue_amount
    ,state_avg_total_expenses_amount
    ,national_affiliate_count
    ,national_avg_total_revenue_amount
    ,national_median_total_revenue_amount
    ,national_avg_total_expenses_amount
    ,is_latest_year_indicator
    ,is_global_latest_year_indicator
    ,in_5yr_window_indicator

FROM {{ ref('rpt_revenue_expense_sidebyside') }}
