-- ============================================================================
-- Gold: fact_filing_schedule_a_support
-- ============================================================================
-- One row per filing with Schedule A public-support metrics. Part II and
-- Part III values exposed side-by-side so consumers can toggle between the
-- two qualifying tests (170(b)(1)(A)(vi) vs 509(a)(2)) without two separate facts.
-- ============================================================================

{{ 
    config(
        tags=['gold', 'fact', 'schedule_a'],
        schema='gold'
    )
}}


WITH src AS (
    SELECT * FROM {{ ref('enr_affiliate_schedule_a')}}
),

aff AS (
    SELECT affiliate_key, ein,hfhi_account_name,affiliate_name FROM {{ ref('dim_affiliate')}}
)

SELECT
    a.affiliate_key,
    s.ein,
    s.tax_year,
    s.form_type,
    s.is_hfhi_affiliate,
    s.hfhi_partner_id,
    s.hfhi_account_name,
    s.affiliate_name,
    s.affiliate_state,

    s.has_schedule_a,
    s.org_type_church_ind,
    s.org_type_school_ind,
    s.org_type_hospital_ind,
    s.org_type_agri_research_ind,
    s.org_type_govt_unit_ind,
    s.org_type_public_170_ind,
    s.org_type_public_509_ind,
    s.org_type_supporting_org_ind,
    s.org_type_public_safety_ind,

    s.part2_public_support_cy_amt,
    s.part2_total_support_cy_amt,
    {{ to_pct('s.part2_public_support_pct') }}       AS part2_public_support_pct,
    {{ to_pct('s.part2_public_support_pct_prior') }} AS part2_public_support_pct_prior,

    s.part3_public_support_cy_amt,
    s.part3_total_support_cy_amt,
    {{ to_pct('s.part3_public_support_pct') }}       AS part3_public_support_pct,
    {{ to_pct('s.part3_public_support_pct_prior') }} AS part3_public_support_pct_prior,
    s._source_file,
    s._bronze_ingested_at,
    s._run_id,
    s._bronze_schema_version,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM src s
LEFT JOIN aff a
    ON s.ein = a.ein;

