{{
    config(
        materialized = 'table',
        schema       = 'silver',
    )
}}

with officers as (

    select o.*
    from {{ ref('stg_form990_officer') }} o
    inner join {{ ref('int_filing_dedup') }} d
        on  o.ein          = d.ein
        and o.tax_year     = d.tax_year
        and o.form_type    = d.form_type
        and o._source_file = d._source_file

),

filing_meta as (

    select ein, tax_year, form_type, organization_name
    from {{ ref('enr_affiliate_filing') }}

),

enriched as (

    select
        o.ein,
        fm.organization_name,
        a.affiliate_name,
        o.tax_year,
        o.tax_period_end,
        o.form_type,
        o.person_nm,
        o.business_name,
        coalesce(o.person_nm, o.business_name)  as officer_name,
        o.title_txt,
        o.average_hours_per_week_rt,
        o.average_hours_per_week_related_org_rt,
        o.individual_trustee_or_director_ind,
        o.institutional_trustee_ind,
        o.officer_ind,
        o.key_employee_ind,
        o.highest_compensated_employee_ind,
        o.former_ofcr_director_trustee_ind,
        o.reportable_comp_from_org_amt,
        o.reportable_comp_from_rltd_org_amt,
        o.other_compensation_amt,
        coalesce(o.reportable_comp_from_org_amt,    0)
            + coalesce(o.reportable_comp_from_rltd_org_amt, 0)
            + coalesce(o.other_compensation_amt,            0) as total_compensation_amt,

        xxhash64(concat_ws('|',
            o.ein,
            cast(o.tax_year as string),
            o.form_type,
            coalesce(o.person_nm,                        ''),
            coalesce(o.business_name,                    ''),
            coalesce(o.title_txt,                        ''),
            coalesce(cast(o.reportable_comp_from_org_amt     as string), ''),
            coalesce(cast(o.reportable_comp_from_rltd_org_amt as string), ''),
            coalesce(cast(o.other_compensation_amt           as string), '')
        ))                                                      as officer_row_hash,

        -- Affiliate enrichment
        a.hfhi_partner_id,
        cast(null as string)            as hfhi_account_name,
        a.affiliate_state,
        (a.affiliate_ein is not null)   as is_hfhi_affiliate,

        -- Audit trailer
        o._source_file,
        o._bronze_ingested_at,
        o._run_id,
        o._bronze_schema_version,
        current_timestamp()             as _silver_processed_at

    from officers o
    left join filing_meta fm
        on  o.ein      = fm.ein
        and o.tax_year = fm.tax_year
        and o.form_type = fm.form_type
    left join {{ ref('stg_master_affiliates') }} a on o.ein = a.affiliate_ein
    qualify row_number() over (
        partition by
            o.ein, o.tax_year, o.form_type,
            coalesce(o.person_nm, o.business_name), o.title_txt
        order by o._bronze_ingested_at desc
    ) = 1

)

{% if is_incremental() %}
select * from enriched
where _bronze_ingested_at > (
    select coalesce(max(_bronze_ingested_at), timestamp '1900-01-01') from {{ this }}
)
{% else %}
select * from enriched
{% endif %}
