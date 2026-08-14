-- v_officer_detail — BI binding view (pass-through)
-- ----------------------------------------------------------------------------
-- Part VII data is publicly disclosed under IRC §6104. No PII gating
-- applied per Phase 1 scope. Surfaced directly to dashboards.
-- ============================================================================

SELECT 
    affiliate_key
    ,ein
    ,tax_year
    ,form_type
    ,is_hfhi_affiliate
    ,hfhi_partner_id
    ,hfhi_account_name
    ,affiliate_name
    ,affiliate_state
    ,officer_row_hash
    ,officer_name
    ,title_text
    ,average_hours_per_week_filing_org_rate
    ,average_hours_per_week_related_org_rate
    ,compensation_from_filing_org_amount
    ,compensation_from_related_orgs_amount
    ,other_compensation_amount
    ,total_compensation_amount
    ,is_officer_indicator
    ,is_individual_trustee_or_director_indicator
    ,is_institutional_trustee_indicator
    ,is_key_employee_indicator
    ,is_highest_compensated_employee_indicator
    ,is_former_officer_director_trustee_indicator
    ,has_missing_role_classification_indicator
    ,top_comp_rank_within_filing
    ,pct_of_filing_officer_compensation_percentage
    ,is_latest_year_indicator
    ,is_global_latest_year_indicator
    ,in_5yr_window_indicator
FROM {{ ref('rpt_officer_detail') }}
