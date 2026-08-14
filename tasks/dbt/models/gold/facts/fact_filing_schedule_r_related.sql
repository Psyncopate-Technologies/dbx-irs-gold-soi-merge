-- ============================================================================
-- fact_filing_schedule_r_related — Related-entity fact (Schedule R)
-- ----------------------------------------------------------------------------
-- One row per (filing × related entity). Schedule R Parts I-V unioned in
-- Silver, surfaced here with conformed affiliate_key.
--
-- Includes related entity name, type, tax-exempt status, and address fields
-- (added in March 2026 — see Silver enr_affiliate_schedule_r).
--
-- Merge key: schedule_r_row_hash (from Silver).
--
-- Grain: 1 row per (ein × tax_year × form_type × schedule_r_part × schedule_r_row_hash)
-- Materialization: table
-- ============================================================================

{{ 
    config(
        tags=['gold', 'fact', 'schedule_r'],
        schema='gold'
    )
}}

WITH src AS (
    SELECT * FROM {{ ref('enr_affiliate_schedule_r') }}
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
    s.tax_period_end, 
    s.schedule_r_part,
    s.related_entity_name, 
    s.related_entity_ein, 
    s.primary_activity_txt,
    s.legal_domicile_state_cd, 
    s.legal_domicile_foreign_country_cd,
    s.address_line1_txt, 
    s.city_nm, 
    s.zip_cd,
    s.total_income_amt, 
    s.end_of_year_assets_amt, 
    s.share_of_total_income_amt, 
    s.share_of_eoy_assets_amt, 
    s.percentage_ownership,
    s.direct_controlling_entity_cd,
    s.exempt_code_section_cd,
    s.public_charity_status_cd,
    s.predominant_income_cd,
    {{ expand_entity_type('s.entity_type_cd') }}      AS entity_type_cd,
    {{ expand_transaction_type('s.transaction_type_cd') }} AS transaction_type_cd,
    s.transaction_amount,
    s.schedule_r_row_hash,
    s._source_file,
    s._bronze_ingested_at,
    s._run_id,
    s._bronze_schema_version,
    s._silver_processed_at,
    CURRENT_TIMESTAMP() AS _gold_processed_at
FROM src s
LEFT JOIN aff a ON s.ein = a.ein