{{
    config(
        materialized = 'table',
        schema       = 'silver',
    )
}}

with schedule_a as (

    select s.*
    from {{ ref('stg_form990_schedule_a') }} s
    inner join {{ ref('int_filing_dedup') }} d
        on  s.ein          = d.ein
        and s.tax_year     = d.tax_year
        and s.form_type    = d.form_type
        and s._source_file = d._source_file

),

filing_meta as (

    select ein, tax_year, form_type, organization_name
    from {{ ref('enr_affiliate_filing') }}

),

enriched as (

    select
        s.ein,
        fm.organization_name,
        a.affiliate_name,
        s.tax_year,
        s.tax_period_end,
        s.form_type,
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
        s.part2_public_support_pct,
        s.part2_public_support_pct_prior,
        s.part3_public_support_cy_amt,
        s.part3_total_support_cy_amt,
        s.part3_public_support_pct,
        s.part3_public_support_pct_prior,

        -- Affiliate enrichment
        a.hfhi_partner_id,
        cast(null as string)            as hfhi_account_name,
        a.affiliate_state,
        (a.affiliate_ein is not null)   as is_hfhi_affiliate,

        -- Audit trailer
        s._source_file,
        s._bronze_ingested_at,
        s._run_id,
        s._bronze_schema_version,
        current_timestamp()             as _silver_processed_at

    from schedule_a s
    left join filing_meta fm
        on  s.ein      = fm.ein
        and s.tax_year = fm.tax_year
        and s.form_type = fm.form_type
    left join {{ ref('stg_master_affiliates') }} a on s.ein = a.affiliate_ein

)

{% if is_incremental() %}
select * from enriched
where _bronze_ingested_at > (
    select coalesce(max(_bronze_ingested_at), timestamp '1900-01-01') from {{ this }}
)
{% else %}
select * from enriched
{% endif %}
