{{ config(materialized='view') }}

-- Schedule A — Public Charity Status and Public Support.
-- Part I: org-type indicators. Parts II/III: 5-year public-support tests.

with source as (
    select * from {{ source('bronze', 'form_990_raw') }}
),

renamed as (
    select
        -- Identifiers
        ein,
        cast(tax_year as int)                                                                                               as tax_year,
        cast(tax_period_end as date)                                                                                        as tax_period_end,
        cast('990' as string)                                                                                               as form_type,

        -- Presence flag
        (get_json_object(return_data, '$.IRS990ScheduleA') is not null)                                                    as has_schedule_a,

        -- Part I — Organization type indicators
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990ScheduleA.ChurchInd'), get_json_object(return_data, '$.IRS990ScheduleA.Church170b1AiInd'))") }}                                   as org_type_church_ind,
        {{ irs_bool("get_json_object(return_data, '$.IRS990ScheduleA.School170b1AiiInd')") }}                                                                                                         as org_type_school_ind,
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990ScheduleA.Hospital170b1AiiiInd'), get_json_object(return_data, '$.IRS990ScheduleA.HospitalOrMedicalResearchOrg170b1AiiiInd'))") }} as org_type_hospital_ind,
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990ScheduleA.AgricultureResearchOrg170b1A9Ind'), get_json_object(return_data, '$.IRS990ScheduleA.AgriResearchOrg170b1AixInd'))") }}  as org_type_agri_research_ind,
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990ScheduleA.GovernmentalUnitInd'), get_json_object(return_data, '$.IRS990ScheduleA.GovernmentUnit170b1AvInd'))") }}                  as org_type_govt_unit_ind,
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990ScheduleA.PubliclySupportedOrg170b1AviInd'), get_json_object(return_data, '$.IRS990ScheduleA.Org170b1A6Ind'), get_json_object(return_data, '$.IRS990ScheduleA.PublicOrganization170Ind'), get_json_object(return_data, '$.IRS990ScheduleA.CommunityTrustInd'))") }} as org_type_public_170_ind,
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990ScheduleA.PubliclySupportedOrg509a2Ind'), get_json_object(return_data, '$.IRS990ScheduleA.InformationSchedule509a2'))") }}        as org_type_public_509_ind,
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990ScheduleA.SupportingOrg509a3Ind'), get_json_object(return_data, '$.IRS990ScheduleA.SupportingOrganization509a3Ind'))") }}         as org_type_supporting_org_ind,
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990ScheduleA.TestingPublicSafetyOrg509a4Ind'), get_json_object(return_data, '$.IRS990ScheduleA.TestPublicSafetyInd'))") }}           as org_type_public_safety_ind,

        -- Part II — 170(b)(1)(A)(vi) public-support test (5-year period)
        cast(coalesce(
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportCY170Grp.TotalAmt'),
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportTotal170Amt')
        ) as double)                                                                                                        as part2_public_support_cy_amt,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990ScheduleA.TotalSupportCY170Grp.TotalAmt'),
            get_json_object(return_data, '$.IRS990ScheduleA.TotalSupportAmt')
        ) as double)                                                                                                        as part2_total_support_cy_amt,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportCY170Pct'),
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportPct170'),
            get_json_object(return_data, '$.IRS990ScheduleA.ThirtyThreeAndAThirdSupportPct')
        ) as double)                                                                                                        as part2_public_support_pct,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportPY170Pct'),
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportPctPriorYear170'),
            get_json_object(return_data, '$.IRS990ScheduleA.ThirtyThreeAndAThirdSupportPriorPct')
        ) as double)                                                                                                        as part2_public_support_pct_prior,

        -- Part III — 509(a)(2) public-support test
        cast(coalesce(
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportCY509Grp.TotalAmt'),
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportTotal509Amt')
        ) as double)                                                                                                        as part3_public_support_cy_amt,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990ScheduleA.TotalSupportCalendarYearGrp.TotalAmt'),
            get_json_object(return_data, '$.IRS990ScheduleA.TotalSupportCY509Grp.TotalAmt'),
            get_json_object(return_data, '$.IRS990ScheduleA.TotalSupportAmt509')
        ) as double)                                                                                                        as part3_total_support_cy_amt,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportCY509Pct'),
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportPct509'),
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportPercentage509')
        ) as double)                                                                                                        as part3_public_support_pct,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportPY509Pct'),
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportPctPriorYear509'),
            get_json_object(return_data, '$.IRS990ScheduleA.PublicSupportPercentagePriorYear509')
        ) as double)                                                                                                        as part3_public_support_pct_prior,

        -- Audit trailer
        _source_file,
        _ingested_at                                                                                                        as _bronze_ingested_at,
        _run_id,
        _schema_version                                                                                                     as _bronze_schema_version,
        current_timestamp()                                                                                                 as _silver_processed_at

    from source
)

select * from renamed
