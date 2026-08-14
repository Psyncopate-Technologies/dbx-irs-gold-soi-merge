{{ config(materialized='view') }}

-- Schedule R — Related Organizations. Parts I-V unioned.
-- Each part is exploded separately then unioned. One row per related entity per filing.
-- IRS returns a single entity as a JSON object {} instead of array [] — normalised with CASE/CONCAT before from_json.

with source as (
    select
        ein,
        cast(tax_year as int)       as tax_year,
        cast(tax_period_end as date) as tax_period_end,
        return_data,
        _source_file,
        _ingested_at                as _bronze_ingested_at,
        _run_id,
        _schema_version             as _bronze_schema_version
    from {{ source('bronze', 'form_990_raw') }}
    where get_json_object(return_data, '$.IRS990ScheduleR') is not null
),

-- Part I — Disregarded entities
part_i_exploded as (
    select
        ein, tax_year, tax_period_end,
        entity,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from source
    lateral view outer explode(
        from_json(
            case
                when left(get_json_object(return_data, '$.IRS990ScheduleR.IdDisregardedEntitiesGrp'), 1) = '{'
                then concat('[', get_json_object(return_data, '$.IRS990ScheduleR.IdDisregardedEntitiesGrp'), ']')
                else get_json_object(return_data, '$.IRS990ScheduleR.IdDisregardedEntitiesGrp')
            end,
            'array<struct<
                NameOfDisregardedEntityTxt: string,
                DisregardedEntityName: struct<BusinessNameLine1Txt: string>,
                EIN: string,
                PrimaryActivityTxt: string,
                PrimaryActivitiesTxt: string,
                LegalDomicileStateCd: string,
                DirectControllingNACd: string,
                DirectControllingEntityName: struct<BusinessNameLine1Txt: string>,
                TotalIncomeAmt: string,
                EndOfYearAssetsAmt: string,
                USAddress: struct<AddressLine1Txt: string, CityNm: string, ZIPCd: string>,
                ForeignAddressGrp: struct<AddressLine1Txt: string, CityNm: string, PostalCd: string>
            >>'
        )
    ) as entity
    where get_json_object(return_data, '$.IRS990ScheduleR.IdDisregardedEntitiesGrp') is not null
),

part_i as (
    select
        ein, tax_year, tax_period_end,
        cast('990' as string)                                                                       as form_type,
        'I - Disregarded Entities'                                                                  as schedule_r_part,
        coalesce(entity.DisregardedEntityName.BusinessNameLine1Txt, entity.NameOfDisregardedEntityTxt) as related_entity_name,
        entity.EIN                                                                                  as related_entity_ein,
        coalesce(entity.PrimaryActivitiesTxt, entity.PrimaryActivityTxt)                           as primary_activity_txt,
        entity.LegalDomicileStateCd                                                                 as legal_domicile_state_cd,
        cast(null as string)                                                                        as legal_domicile_foreign_country_cd,
        coalesce(entity.USAddress.AddressLine1Txt, entity.ForeignAddressGrp.AddressLine1Txt)       as address_line1_txt,
        coalesce(entity.USAddress.CityNm, entity.ForeignAddressGrp.CityNm)                         as city_nm,
        coalesce(entity.USAddress.ZIPCd, entity.ForeignAddressGrp.PostalCd)                        as zip_cd,
        cast(entity.TotalIncomeAmt as double)                                                       as total_income_amt,
        cast(entity.EndOfYearAssetsAmt as double)                                                   as end_of_year_assets_amt,
        coalesce(entity.DirectControllingEntityName.BusinessNameLine1Txt, entity.DirectControllingNACd) as direct_controlling_entity_cd,
        cast(null as string)                                                                        as exempt_code_section_cd,
        cast(null as string)                                                                        as public_charity_status_cd,
        cast(null as string)                                                                        as predominant_income_cd,
        cast(null as double)                                                                        as share_of_total_income_amt,
        cast(null as double)                                                                        as share_of_eoy_assets_amt,
        cast(null as double)                                                                        as percentage_ownership,
        cast(null as string)                                                                        as entity_type_cd,
        cast(null as string)                                                                        as transaction_type_cd,
        cast(null as double)                                                                        as transaction_amount,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from part_i_exploded
    where entity is not null
),

-- Part II — Related tax-exempt organizations
part_ii_exploded as (
    select
        ein, tax_year, tax_period_end,
        entity,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from source
    lateral view outer explode(
        from_json(
            case
                when left(get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedTaxExemptOrgGrp'), 1) = '{'
                then concat('[', get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedTaxExemptOrgGrp'), ']')
                else get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedTaxExemptOrgGrp')
            end,
            'array<struct<
                OrganizationName: struct<BusinessNameLine1Txt: string>,
                DisregardedEntityName: struct<BusinessNameLine1Txt: string>,
                EIN: string,
                PrimaryActivityTxt: string,
                PrimaryActivitiesTxt: string,
                LegalDomicileStateCd: string,
                LegalDomicileForeignCountryCd: string,
                ExemptCodeSectionTxt: string,
                PublicCharityStatusTxt: string,
                DirectControllingNACd: string,
                DirectControllingName: struct<BusinessNameLine1Txt: string>,
                DirectControllingEntityName: struct<BusinessNameLine1Txt: string>,
                ControlledOrganizationInd: string,
                USAddress: struct<AddressLine1Txt: string, CityNm: string, ZIPCd: string>,
                ForeignAddressGrp: struct<AddressLine1Txt: string, CityNm: string, PostalCd: string>
            >>'
        )
    ) as entity
    where get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedTaxExemptOrgGrp') is not null
),

part_ii as (
    select
        ein, tax_year, tax_period_end,
        cast('990' as string)                                                                       as form_type,
        'II - Related Tax-Exempt Organizations'                                                     as schedule_r_part,
        coalesce(entity.OrganizationName.BusinessNameLine1Txt, entity.DisregardedEntityName.BusinessNameLine1Txt) as related_entity_name,
        entity.EIN                                                                                  as related_entity_ein,
        coalesce(entity.PrimaryActivitiesTxt, entity.PrimaryActivityTxt)                           as primary_activity_txt,
        entity.LegalDomicileStateCd                                                                 as legal_domicile_state_cd,
        entity.LegalDomicileForeignCountryCd                                                        as legal_domicile_foreign_country_cd,
        coalesce(entity.USAddress.AddressLine1Txt, entity.ForeignAddressGrp.AddressLine1Txt)       as address_line1_txt,
        coalesce(entity.USAddress.CityNm, entity.ForeignAddressGrp.CityNm)                         as city_nm,
        coalesce(entity.USAddress.ZIPCd, entity.ForeignAddressGrp.PostalCd)                        as zip_cd,
        cast(null as double)                                                                        as total_income_amt,
        cast(null as double)                                                                        as end_of_year_assets_amt,
        coalesce(entity.DirectControllingNACd, entity.DirectControllingName.BusinessNameLine1Txt, entity.DirectControllingEntityName.BusinessNameLine1Txt) as direct_controlling_entity_cd,
        entity.ExemptCodeSectionTxt                                                                 as exempt_code_section_cd,
        entity.PublicCharityStatusTxt                                                               as public_charity_status_cd,
        cast(null as string)                                                                        as predominant_income_cd,
        cast(null as double)                                                                        as share_of_total_income_amt,
        cast(null as double)                                                                        as share_of_eoy_assets_amt,
        cast(null as double)                                                                        as percentage_ownership,
        cast(null as string)                                                                        as entity_type_cd,
        cast(null as string)                                                                        as transaction_type_cd,
        cast(null as double)                                                                        as transaction_amount,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from part_ii_exploded
    where entity is not null
),

-- Part III — Related taxable partnerships
part_iii_exploded as (
    select
        ein, tax_year, tax_period_end,
        entity,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from source
    lateral view outer explode(
        from_json(
            case
                when left(get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedOrgTxblPartnershipGrp'), 1) = '{'
                then concat('[', get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedOrgTxblPartnershipGrp'), ']')
                else get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedOrgTxblPartnershipGrp')
            end,
            'array<struct<
                OrganizationName: struct<BusinessNameLine1Txt: string>,
                RelatedOrganizationName: struct<BusinessNameLine1Txt: string>,
                EIN: string,
                PrimaryActivityTxt: string,
                PrimaryActivitiesTxt: string,
                LegalDomicileStateCd: string,
                LegalDomicileForeignCountryCd: string,
                PredominantIncomeTypeTxt: string,
                DirectControllingNACd: string,
                DirectControllingName: struct<BusinessNameLine1Txt: string>,
                DirectControllingEntityName: struct<BusinessNameLine1Txt: string>,
                ShareOfTotalIncomeAmt: string,
                ShareOfEndOfYearAssetsAmt: string,
                ShareOfEOYAssetsAmt: string,
                OwnershipPct: string,
                USAddress: struct<AddressLine1Txt: string, CityNm: string, ZIPCd: string>,
                ForeignAddressGrp: struct<AddressLine1Txt: string, CityNm: string, PostalCd: string>
            >>'
        )
    ) as entity
    where get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedOrgTxblPartnershipGrp') is not null
),

part_iii as (
    select
        ein, tax_year, tax_period_end,
        cast('990' as string)                                                                       as form_type,
        'III - Related Taxable Partnerships'                                                        as schedule_r_part,
        coalesce(entity.RelatedOrganizationName.BusinessNameLine1Txt, entity.OrganizationName.BusinessNameLine1Txt) as related_entity_name,
        entity.EIN                                                                                  as related_entity_ein,
        coalesce(entity.PrimaryActivitiesTxt, entity.PrimaryActivityTxt)                           as primary_activity_txt,
        entity.LegalDomicileStateCd                                                                 as legal_domicile_state_cd,
        entity.LegalDomicileForeignCountryCd                                                        as legal_domicile_foreign_country_cd,
        coalesce(entity.USAddress.AddressLine1Txt, entity.ForeignAddressGrp.AddressLine1Txt)       as address_line1_txt,
        coalesce(entity.USAddress.CityNm, entity.ForeignAddressGrp.CityNm)                         as city_nm,
        coalesce(entity.USAddress.ZIPCd, entity.ForeignAddressGrp.PostalCd)                        as zip_cd,
        cast(null as double)                                                                        as total_income_amt,
        cast(null as double)                                                                        as end_of_year_assets_amt,
        coalesce(entity.DirectControllingNACd, entity.DirectControllingName.BusinessNameLine1Txt, entity.DirectControllingEntityName.BusinessNameLine1Txt) as direct_controlling_entity_cd,
        cast(null as string)                                                                        as exempt_code_section_cd,
        cast(null as string)                                                                        as public_charity_status_cd,
        entity.PredominantIncomeTypeTxt                                                             as predominant_income_cd,
        cast(entity.ShareOfTotalIncomeAmt as double)                                                as share_of_total_income_amt,
        cast(coalesce(entity.ShareOfEOYAssetsAmt, entity.ShareOfEndOfYearAssetsAmt) as double)     as share_of_eoy_assets_amt,
        cast(entity.OwnershipPct as double)                                                         as percentage_ownership,
        cast(null as string)                                                                        as entity_type_cd,
        cast(null as string)                                                                        as transaction_type_cd,
        cast(null as double)                                                                        as transaction_amount,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from part_iii_exploded
    where entity is not null
),

-- Part IV — Related taxable corporations / trusts
part_iv_exploded as (
    select
        ein, tax_year, tax_period_end,
        entity,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from source
    lateral view outer explode(
        from_json(
            case
                when left(get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedOrgTxblCorpTrGrp'), 1) = '{'
                then concat('[', get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedOrgTxblCorpTrGrp'), ']')
                else get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedOrgTxblCorpTrGrp')
            end,
            'array<struct<
                OrganizationName: struct<BusinessNameLine1Txt: string>,
                RelatedOrganizationName: struct<BusinessNameLine1Txt: string>,
                EIN: string,
                PrimaryActivityTxt: string,
                PrimaryActivitiesTxt: string,
                LegalDomicileStateCd: string,
                LegalDomicileForeignCountryCd: string,
                DirectControllingNACd: string,
                DirectControllingName: struct<BusinessNameLine1Txt: string>,
                DirectControllingEntityName: struct<BusinessNameLine1Txt: string>,
                EntityTypeCd: string,
                ShareOfTotalIncomeAmt: string,
                ShareOfEndOfYearAssetsAmt: string,
                ShareOfEOYAssetsAmt: string,
                OwnershipPct: string,
                USAddress: struct<AddressLine1Txt: string, CityNm: string, ZIPCd: string>,
                ForeignAddressGrp: struct<AddressLine1Txt: string, CityNm: string, PostalCd: string>
            >>'
        )
    ) as entity
    where get_json_object(return_data, '$.IRS990ScheduleR.IdRelatedOrgTxblCorpTrGrp') is not null
),

part_iv as (
    select
        ein, tax_year, tax_period_end,
        cast('990' as string)                                                                       as form_type,
        'IV - Related Taxable Corporations/Trusts'                                                  as schedule_r_part,
        coalesce(entity.RelatedOrganizationName.BusinessNameLine1Txt, entity.OrganizationName.BusinessNameLine1Txt) as related_entity_name,
        entity.EIN                                                                                  as related_entity_ein,
        coalesce(entity.PrimaryActivitiesTxt, entity.PrimaryActivityTxt)                           as primary_activity_txt,
        entity.LegalDomicileStateCd                                                                 as legal_domicile_state_cd,
        entity.LegalDomicileForeignCountryCd                                                        as legal_domicile_foreign_country_cd,
        coalesce(entity.USAddress.AddressLine1Txt, entity.ForeignAddressGrp.AddressLine1Txt)       as address_line1_txt,
        coalesce(entity.USAddress.CityNm, entity.ForeignAddressGrp.CityNm)                         as city_nm,
        coalesce(entity.USAddress.ZIPCd, entity.ForeignAddressGrp.PostalCd)                        as zip_cd,
        cast(null as double)                                                                        as total_income_amt,
        cast(null as double)                                                                        as end_of_year_assets_amt,
        coalesce(entity.DirectControllingNACd, entity.DirectControllingName.BusinessNameLine1Txt, entity.DirectControllingEntityName.BusinessNameLine1Txt) as direct_controlling_entity_cd,
        cast(null as string)                                                                        as exempt_code_section_cd,
        cast(null as string)                                                                        as public_charity_status_cd,
        cast(null as string)                                                                        as predominant_income_cd,
        cast(entity.ShareOfTotalIncomeAmt as double)                                                as share_of_total_income_amt,
        cast(coalesce(entity.ShareOfEOYAssetsAmt, entity.ShareOfEndOfYearAssetsAmt) as double)     as share_of_eoy_assets_amt,
        cast(entity.OwnershipPct as double)                                                         as percentage_ownership,
        entity.EntityTypeCd                                                                         as entity_type_cd,
        cast(null as string)                                                                        as transaction_type_cd,
        cast(null as double)                                                                        as transaction_amount,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from part_iv_exploded
    where entity is not null
),

-- Part V — Transactions with related organizations
part_v_exploded as (
    select
        ein, tax_year, tax_period_end,
        entity,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from source
    lateral view outer explode(
        from_json(
            case
                when left(get_json_object(return_data, '$.IRS990ScheduleR.TransactionsRelatedOrgGrp'), 1) = '{'
                then concat('[', get_json_object(return_data, '$.IRS990ScheduleR.TransactionsRelatedOrgGrp'), ']')
                else get_json_object(return_data, '$.IRS990ScheduleR.TransactionsRelatedOrgGrp')
            end,
            'array<struct<
                OrganizationName: struct<BusinessNameLine1Txt: string>,
                OtherOrganizationName: struct<BusinessNameLine1Txt: string>,
                EIN: string,
                TransactionTypeTxt: string,
                InvolvedAmt: string
            >>'
        )
    ) as entity
    where get_json_object(return_data, '$.IRS990ScheduleR.TransactionsRelatedOrgGrp') is not null
),

part_v as (
    select
        ein, tax_year, tax_period_end,
        cast('990' as string)                                                                       as form_type,
        'V - Transactions with Related Organizations'                                               as schedule_r_part,
        coalesce(entity.OtherOrganizationName.BusinessNameLine1Txt, entity.OrganizationName.BusinessNameLine1Txt) as related_entity_name,
        entity.EIN                                                                                  as related_entity_ein,
        cast(null as string)                                                                        as primary_activity_txt,
        cast(null as string)                                                                        as legal_domicile_state_cd,
        cast(null as string)                                                                        as legal_domicile_foreign_country_cd,
        cast(null as string)                                                                        as address_line1_txt,
        cast(null as string)                                                                        as city_nm,
        cast(null as string)                                                                        as zip_cd,
        cast(null as double)                                                                        as total_income_amt,
        cast(null as double)                                                                        as end_of_year_assets_amt,
        cast(null as string)                                                                        as direct_controlling_entity_cd,
        cast(null as string)                                                                        as exempt_code_section_cd,
        cast(null as string)                                                                        as public_charity_status_cd,
        cast(null as string)                                                                        as predominant_income_cd,
        cast(null as double)                                                                        as share_of_total_income_amt,
        cast(null as double)                                                                        as share_of_eoy_assets_amt,
        cast(null as double)                                                                        as percentage_ownership,
        cast(null as string)                                                                        as entity_type_cd,
        entity.TransactionTypeTxt                                                                   as transaction_type_cd,
        cast(entity.InvolvedAmt as double)                                                          as transaction_amount,
        _source_file, _bronze_ingested_at, _run_id, _bronze_schema_version
    from part_v_exploded
    where entity is not null
),

unioned as (
    select * from part_i
    union all
    select * from part_ii
    union all
    select * from part_iii
    union all
    select * from part_iv
    union all
    select * from part_v
)

select
    *,
    current_timestamp() as _silver_processed_at
from unioned
