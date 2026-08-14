-- ============================================================================
-- v_affiliate_scorecard — BI binding view
-- ----------------------------------------------------------------------------
-- Filters to is_latest_year_indicator = TRUE for card-level dashboard use
-- (one row per affiliate showing current state). For trend/history views,
-- use v_affiliate_yoy_financial which returns all years.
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
    ,current_year_total_expenses_amount
    ,current_year_revenues_less_expenses_amount
    ,total_assets_eoy_amount
    ,total_liabilities_eoy_amount
    ,net_assets_fund_balance_eoy_amount
    ,prior_year_total_revenue_amount
    ,prior_year_total_expenses_amount
    ,prior_year_net_amount
    ,prior_year_total_assets_eoy_amount
    ,prior_year_net_assets_eoy_amount
    ,revenue_yoy_change_percentage
    ,expense_yoy_change_percentage
    ,net_yoy_change_percentage
    ,total_assets_yoy_change_percentage
    ,net_assets_yoy_change_percentage
    ,operating_margin_percentage
    ,expense_ratio_percentage
    ,filed_form_990_indicator
    ,filed_form_990ez_indicator
    ,has_schedule_a_indicator
    ,has_schedule_r_indicator
    ,schedule_r_row_count
    ,schedule_r_parts_count
    ,schedule_a_part_2_public_support_percentage
    ,schedule_a_part_3_public_support_percentage
    ,officer_count
    ,compensated_officer_count
    ,is_top_decile_revenue_indicator
    total_employee_count
     -- Financial health indicators 
    ,program_expense_ratio
    ,program_expense_classification
    ,program_expense_ratio_3yr_avg
    ,program_expense_classification_3yr_avg
    ,liabilities_to_assets_ratio
    ,liabilities_to_assets_classification
    ,liabilities_to_assets_ratio_3yr_avg
    ,liabilities_to_assets_classification_3yr_avg
    ,is_latest_year_indicator
    ,is_global_latest_year_indicator
    ,in_5yr_window_indicator
FROM {{ ref('rpt_affiliate_scorecard') }}
-- WHERE is_latest_year_indicator = TRUE
