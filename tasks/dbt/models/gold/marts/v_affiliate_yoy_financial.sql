-- ============================================================================
-- v_affiliate_yoy_financial — BI binding view (pass-through)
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
    ,is_latest_year_indicator
    ,is_global_latest_year_indicator
    ,in_5yr_window_indicator
FROM {{ ref('rpt_affiliate_yoy_financial') }}
