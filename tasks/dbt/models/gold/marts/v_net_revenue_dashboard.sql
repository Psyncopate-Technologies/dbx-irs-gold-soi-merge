-- ============================================================================
-- v_net_revenue_dashboard — BI binding view (pass-through)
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
    ,net_margin_percentage
    ,prior_year_net_amount
    ,yoy_net_change_amount
    ,yoy_net_change_percentage
    ,is_latest_year_indicator
    ,is_global_latest_year_indicator
    ,in_5yr_window_indicator
FROM {{ ref('rpt_net_revenue_dashboard') }}
