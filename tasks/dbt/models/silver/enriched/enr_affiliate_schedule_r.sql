{{
    config(
        materialized = 'table',
        schema       = 'silver',
    )
}}

with schedule_r as (

    select s.*
    from {{ ref('stg_form990_schedule_r') }} s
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
        s.direct_controlling_entity_cd,
        s.exempt_code_section_cd,
        s.public_charity_status_cd,
        s.predominant_income_cd,
        s.share_of_total_income_amt,
        s.share_of_eoy_assets_amt,
        s.percentage_ownership,
        s.entity_type_cd,
        s.transaction_type_cd,
        s.transaction_amount,

        xxhash64(concat_ws('|',
            s.ein,
            cast(s.tax_year as string),
            s.form_type,
            s.schedule_r_part,
            coalesce(s.related_entity_name,              ''),
            coalesce(s.related_entity_ein,               ''),
            coalesce(s.entity_type_cd,                   ''),
            coalesce(s.transaction_type_cd,              ''),
            coalesce(cast(s.transaction_amount           as string), ''),
            coalesce(cast(s.share_of_total_income_amt    as string), ''),
            coalesce(cast(s.share_of_eoy_assets_amt      as string), ''),
            coalesce(cast(s.percentage_ownership         as string), '')
        ))                                                      as schedule_r_row_hash,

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

    from schedule_r s
    left join filing_meta fm
        on  s.ein      = fm.ein
        and s.tax_year = fm.tax_year
        and s.form_type = fm.form_type
    left join {{ ref('stg_master_affiliates') }} a on s.ein = a.affiliate_ein
    qualify row_number() over (
        partition by
            s.ein, s.tax_year, s.form_type, s.schedule_r_part,
            coalesce(s.related_entity_name, ''), coalesce(s.related_entity_ein, '')
        order by s._bronze_ingested_at desc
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
