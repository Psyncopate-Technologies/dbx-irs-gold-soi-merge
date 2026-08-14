-- ============================================================================
-- fact_filing_officer_compensation — Officer / key employee compensation fact
-- ----------------------------------------------------------------------------
-- One row per (filing × officer). Denormalizes enr_affiliate_officer with
-- conformed affiliate_key.
--
-- Part VII data is publicly disclosed under IRC §6104. Per Phase 1 scope,
-- no PII gating is applied — surfaced directly through v_officer_detail.
--
-- Merge key carried through: officer_row_hash (from Silver — unique per
-- (filing, officer) for downstream change tracking).
--
-- Grain: 1 row per (ein × tax_year × form_type × officer_row_hash)
-- Materialization: table
-- ============================================================================

{{ 
    config(
        tags=['gold', 'fact', 'officer_compensation'],
        schema='gold'
    )
}}

WITH src AS (
    SELECT * FROM {{ ref('enr_affiliate_officer') }}
),

aff AS (
    SELECT affiliate_key, ein
    FROM {{ ref('dim_affiliate') }}
)

SELECT
    a.affiliate_key,
    s.ein,
    s.tax_year,
    s.form_type, 
    s.hfhi_partner_id, 
    s.hfhi_account_name, 
    s.affiliate_name, 
    s.affiliate_state, 
    s.is_hfhi_affiliate,
    s.person_nm, 
    s.business_name, 
    s.officer_name,
    s.title_txt, 
    s.average_hours_per_week_rt, 
    s.average_hours_per_week_related_org_rt,
    s.individual_trustee_or_director_ind,
    s.institutional_trustee_ind,
    s.officer_ind,
    s.key_employee_ind,
    s.highest_compensated_employee_ind,
    s.former_ofcr_director_trustee_ind,
    s.reportable_comp_from_org_amt, 
    s.reportable_comp_from_rltd_org_amt, 
    s.other_compensation_amt, 
    s.total_compensation_amt,
    s.officer_row_hash,
    s._source_file,
    s._bronze_ingested_at,
    s._run_id,
    s._bronze_schema_version,
    s._silver_processed_at,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM src s
LEFT JOIN aff a ON s.ein = a.ein