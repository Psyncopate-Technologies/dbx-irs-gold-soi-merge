{{ config(materialized='view') }}

-- Part VII Section A — one row per officer / director / key employee.
-- Uses LATERAL VIEW OUTER EXPLODE to unpack Form990PartVIISectionAGrp array.

with source as (
    select * from {{ source('bronze', 'form_990_raw') }}
),

exploded as (
    select
        ein,
        cast(tax_year as int)       as tax_year,
        cast(tax_period_end as date) as tax_period_end,
        cast('990' as string)       as form_type,
        officer,
        _source_file,
        _ingested_at                as _bronze_ingested_at,
        _run_id,
        _schema_version             as _bronze_schema_version
    from source
    lateral view outer explode(
        from_json(
            get_json_object(return_data, '$.IRS990.Form990PartVIISectionAGrp'),
            'array<struct<
                PersonNm: string,
                BusinessName: struct<BusinessNameLine1Txt: string>,
                TitleTxt: string,
                AverageHoursPerWeekRt: string,
                AverageHoursPerWeekRltdOrgRt: string,
                AverageHoursPerWeekRelatedOrgRt: string,
                IndividualTrusteeOrDirectorInd: string,
                InstitutionalTrusteeInd: string,
                OfficerInd: string,
                KeyEmployeeInd: string,
                HighestCompensatedEmployeeInd: string,
                FormerOfcrDirectorTrusteeInd: string,
                ReportableCompFromOrgAmt: string,
                ReportableCompFromRltdOrgAmt: string,
                OtherCompensationAmt: string
            >>'
        )
    ) as officer
    where get_json_object(return_data, '$.IRS990.Form990PartVIISectionAGrp') is not null
),

renamed as (
    select
        ein,
        tax_year,
        tax_period_end,
        form_type,

        officer.PersonNm                                                        as person_nm,
        officer.BusinessName.BusinessNameLine1Txt                               as business_name,
        officer.TitleTxt                                                        as title_txt,
        cast(officer.AverageHoursPerWeekRt as double)                           as average_hours_per_week_rt,
        cast(coalesce(officer.AverageHoursPerWeekRltdOrgRt, officer.AverageHoursPerWeekRelatedOrgRt) as double) as average_hours_per_week_related_org_rt,
        {{ irs_bool("officer.IndividualTrusteeOrDirectorInd") }}                as individual_trustee_or_director_ind,
        {{ irs_bool("officer.InstitutionalTrusteeInd") }}                       as institutional_trustee_ind,
        {{ irs_bool("officer.OfficerInd") }}                                    as officer_ind,
        {{ irs_bool("officer.KeyEmployeeInd") }}                                as key_employee_ind,
        {{ irs_bool("officer.HighestCompensatedEmployeeInd") }}                 as highest_compensated_employee_ind,
        {{ irs_bool("officer.FormerOfcrDirectorTrusteeInd") }}                  as former_ofcr_director_trustee_ind,
        cast(officer.ReportableCompFromOrgAmt as double)                        as reportable_comp_from_org_amt,
        cast(officer.ReportableCompFromRltdOrgAmt as double)                    as reportable_comp_from_rltd_org_amt,
        cast(officer.OtherCompensationAmt as double)                            as other_compensation_amt,

        _source_file,
        _bronze_ingested_at,
        _run_id,
        _bronze_schema_version,
        current_timestamp()                                                     as _silver_processed_at

    from exploded
    where officer is not null
)

select * from renamed
