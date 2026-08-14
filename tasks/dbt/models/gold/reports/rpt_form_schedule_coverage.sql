-- ============================================================================
-- rpt_form_schedule_coverage — Dashboard 6 (Form and Schedules)
-- ----------------------------------------------------------------------------
-- One row per filing. Form-type indicators + 16 schedule presence flags +
-- Schedule A detail (public support tests, parts count) + Schedule R detail
-- (row/parts counts) + total schedules attached.
--
-- Source: fact_filing + fact_filing_schedule_a_support + fact_filing_schedule_r_related
-- Grain: ein × tax_year × form_type
--
-- ⚠ PATTERN B NOTE: This model aggregates Schedule A independently from the
-- fact. rpt_affiliate_scorecard ALSO aggregates Schedule A independently
-- (parallel logic, not a shared intermediate, not a rpt→rpt dependency).
-- Both models use IDENTICAL logic — consistency enforced by
-- assert_schedule_a_pct_matches_across_rpts.sql. If you update Schedule A
-- aggregation here, update the parallel CTE in rpt_affiliate_scorecard too.
-- ============================================================================


WITH base AS (
    SELECT
        affiliate_key,
        ein,
        tax_year,
        form_type,
        is_hfhi_affiliate,
        hfhi_partner_id,
        hfhi_account_name,
        affiliate_name,
        affiliate_state,
        amended_return_ind,
        -- 16 schedule presence flags
        schedule_a_present,
        schedule_b_present,
        schedule_c_present,
        schedule_d_present,
        schedule_e_present,
        schedule_f_present,
        schedule_g_present,
        schedule_h_present,
        schedule_i_present,
        schedule_j_present,
        schedule_k_present,
        schedule_l_present,
        schedule_m_present,
        schedule_n_present,
        schedule_o_present,
        schedule_r_present
    FROM {{ ref('fact_filing')}}
),

--Parallel Schedule A projection also exists in
-- rpt_affiliate_scorecard.sql. Logic MUST match. See header note.
-- Silver provides ONE row per filing for Schedule A — Part II and Part III
-- data are already pivoted into columns. 
sched_a_data AS (
    SELECT
        ein,
        tax_year,
        form_type,
        part2_public_support_pct AS schedule_a_part_2_public_support_percentage,
        part3_public_support_pct AS schedule_a_part_3_public_support_percentage,
        part2_public_support_pct_prior AS schedule_a_part_2_public_support_prior_year_percentage,
        part3_public_support_pct_prior AS schedule_a_part_3_public_support_prior_year_percentage,
        org_type_church_ind AS org_type_church_indicator, 
        org_type_govt_unit_ind AS org_type_govt_unit_indicator, 
        org_type_supporting_org_ind AS org_type_supporting_org_indicator,
        org_type_public_safety_ind AS org_type_public_safety_indicator,
        org_type_public_170_ind AS org_type_170_indicator,
        org_type_public_509_ind AS org_type_509_indicator,
        org_type_school_ind AS org_type_school_indicator,
        org_type_hospital_ind AS org_type_hospital_indicator,
        org_type_agri_research_ind AS org_type_agri_research_indicator,
        CASE
            WHEN COALESCE(part2_public_support_pct, 0) >= 33.33
              OR COALESCE(part3_public_support_pct, 0) >= 33.33
            THEN TRUE
            ELSE FALSE
        END AS schedule_a_passes_public_support_test_indicator
    FROM {{ ref('fact_filing_schedule_a_support')}}
),

sched_r_agg AS (
    SELECT
        ein,
        tax_year,
        form_type,
        COUNT(*) AS schedule_r_row_count,
        COUNT(DISTINCT schedule_r_part) AS schedule_r_parts_count
    FROM {{ ref('fact_filing_schedule_r_related')}}
    GROUP BY ein, tax_year, form_type
),

max_year AS (
    SELECT MAX(tax_year) AS max_tax_year FROM base
)

SELECT
    -- Identity
    b.affiliate_key,
    b.ein,
    b.hfhi_partner_id,
    b.hfhi_account_name,
    b.affiliate_name,
    b.affiliate_state,
    b.is_hfhi_affiliate,
    b.form_type,
    b.tax_year,
    -- Form-type indicators
    CASE WHEN b.form_type = '990' THEN TRUE ELSE FALSE END AS filed_form_990_indicator,
    CASE WHEN b.form_type = '990EZ' THEN TRUE ELSE FALSE END AS filed_form_990ez_indicator,
    b.amended_return_ind AS amended_return_indicator,
    -- 16 schedule presence flags (NULL → FALSE for cleaner BI filtering)
    COALESCE(b.schedule_a_present, FALSE) AS schedule_a_present,
    COALESCE(b.schedule_b_present, FALSE) AS schedule_b_present,
    COALESCE(b.schedule_c_present, FALSE) AS schedule_c_present,
    COALESCE(b.schedule_d_present, FALSE) AS schedule_d_present,
    COALESCE(b.schedule_e_present, FALSE) AS schedule_e_present,
    COALESCE(b.schedule_f_present, FALSE) AS schedule_f_present,
    COALESCE(b.schedule_g_present, FALSE) AS schedule_g_present,
    COALESCE(b.schedule_h_present, FALSE) AS schedule_h_present,
    COALESCE(b.schedule_i_present, FALSE) AS schedule_i_present,
    COALESCE(b.schedule_j_present, FALSE) AS schedule_j_present,
    COALESCE(b.schedule_k_present, FALSE) AS schedule_k_present,
    COALESCE(b.schedule_l_present, FALSE) AS schedule_l_present,
    COALESCE(b.schedule_m_present, FALSE) AS schedule_m_present,
    COALESCE(b.schedule_n_present, FALSE) AS schedule_n_present,
    COALESCE(b.schedule_o_present, FALSE) AS schedule_o_present,
    COALESCE(b.schedule_r_present, FALSE) AS schedule_r_present,
    -- Schedule A detail (parallels scorecard's Schedule A projection)
    sa.schedule_a_part_2_public_support_percentage,
    sa.schedule_a_part_3_public_support_percentage,
    sa.schedule_a_part_2_public_support_prior_year_percentage,
    sa.schedule_a_part_3_public_support_prior_year_percentage,
    COALESCE(sa.schedule_a_passes_public_support_test_indicator, FALSE)
        AS schedule_a_passes_public_support_test_indicator,
    COALESCE(sa.org_type_church_indicator, FALSE)        AS org_type_church_indicator,
    COALESCE(sa.org_type_govt_unit_indicator, FALSE)     AS org_type_govt_unit_indicator,
    COALESCE(sa.org_type_supporting_org_indicator, FALSE) AS org_type_supporting_org_indicator,
    COALESCE(sa.org_type_public_safety_indicator, FALSE) AS org_type_public_safety_indicator,
    COALESCE(sa.org_type_170_indicator, FALSE) AS org_type_170_indicator,
    COALESCE(sa.org_type_509_indicator, FALSE) AS org_type_509_indicator,
    COALESCE(sa.org_type_school_indicator, FALSE) AS org_type_school_indicator,
    COALESCE(sa.org_type_hospital_indicator, FALSE) AS org_type_hospital_indicator,
    COALESCE(sa.org_type_agri_research_indicator, FALSE) AS org_type_agri_research_indicator,
    -- Schedule R detail
    COALESCE(sr.schedule_r_row_count, 0) AS schedule_r_row_count,
    COALESCE(sr.schedule_r_parts_count, 0) AS schedule_r_parts_count,
    -- Aggregate count of schedules present
    (
        CAST(COALESCE(b.schedule_a_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_b_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_c_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_d_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_e_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_f_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_g_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_h_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_i_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_j_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_k_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_l_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_m_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_n_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_o_present, FALSE) AS INT) +
        CAST(COALESCE(b.schedule_r_present, FALSE) AS INT)
    ) AS total_schedules_attached_count,
    -- Date helpers + audit
    CASE WHEN b.tax_year = MAX(b.tax_year) OVER (PARTITION BY b.ein)
         THEN TRUE ELSE FALSE END
        AS is_latest_year_indicator,
    CASE WHEN b.tax_year = m.max_tax_year THEN TRUE ELSE FALSE END
        AS is_global_latest_year_indicator,
    CASE WHEN b.tax_year >= m.max_tax_year - 4 THEN TRUE ELSE FALSE END
        AS in_5yr_window_indicator,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM base b
LEFT JOIN sched_a_data sa
       ON b.ein = sa.ein
      AND b.tax_year = sa.tax_year
      AND b.form_type = sa.form_type
LEFT JOIN sched_r_agg sr
       ON b.ein = sr.ein
      AND b.tax_year = sr.tax_year
      AND b.form_type = sr.form_type
CROSS JOIN max_year m
;

