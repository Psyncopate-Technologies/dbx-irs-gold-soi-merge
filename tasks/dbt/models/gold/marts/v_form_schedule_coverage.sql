-- ============================================================================
-- v_form_schedule_coverage — BI binding view (pass-through)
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
    ,filed_form_990_indicator
    ,filed_form_990ez_indicator
    ,amended_return_indicator
    ,schedule_a_present
    ,schedule_b_present
    ,schedule_c_present
    ,schedule_d_present
    ,schedule_e_present
    ,schedule_f_present
    ,schedule_g_present
    ,schedule_h_present
    ,schedule_i_present
    ,schedule_j_present
    ,schedule_k_present
    ,schedule_l_present
    ,schedule_m_present
    ,schedule_n_present
    ,schedule_o_present
    ,schedule_r_present
    ,schedule_a_part_2_public_support_percentage
    ,schedule_a_part_3_public_support_percentage
    ,schedule_a_part_2_public_support_prior_year_percentage
    ,schedule_a_part_3_public_support_prior_year_percentage
    ,schedule_a_passes_public_support_test_indicator
    ,org_type_church_indicator
    ,org_type_govt_unit_indicator 
    ,org_type_supporting_org_indicator
    ,org_type_public_safety_indicator
    ,org_type_170_indicator
    ,org_type_509_indicator
    ,org_type_school_indicator
    ,org_type_hospital_indicator
    ,org_type_agri_research_indicator
    ,schedule_r_row_count
    ,schedule_r_parts_count
    ,total_schedules_attached_count
    ,is_latest_year_indicator
    ,is_global_latest_year_indicator
    ,in_5yr_window_indicator
 FROM {{ ref('rpt_form_schedule_coverage') }}
