-- ============================================================================
-- v_government_grants_dashboard — BI binding view (pass-through)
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
    ,government_grants_amount
    ,total_contributions_amount
    ,current_year_total_revenue_amount
    ,government_grants_percentage_of_contributions
    ,government_grants_percentage_of_revenue
    ,prior_year_government_grants_amount
    ,yoy_government_grants_change_amount
    ,yoy_government_grants_change_percentage
    ,government_grants_rank_year
    ,government_grants_rank_year_state
    ,is_latest_year_indicator
    ,is_global_latest_year_indicator
    ,in_5yr_window_indicator
 FROM {{ ref('rpt_government_grants_dashboard') }}