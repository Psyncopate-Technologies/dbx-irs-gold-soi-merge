{{ config(materialized='view') }}

-- Form 990-EZ — header + Part I (revenue/expenses/net) + Part II (compact balance sheet).

with source as (
    select * from {{ source('bronze', 'form_990ez_raw') }}
),

renamed as (
    select
        -- Identifiers
        ein,
        coalesce(
            organization_name,
            get_json_object(return_data, '$.IRS990EZ.BusinessName.BusinessNameLine1Txt')
        )                                                                                           as organization_name,
        cast(tax_year as int)                                                                       as tax_year,
        cast(tax_period_begin as date)                                                              as tax_period_begin,
        cast(tax_period_end as date)                                                                as tax_period_end,
        return_type_cd,
        return_version,
        cast(return_ts as timestamp)                                                                as _return_timestamp,
        cast('990EZ' as string)                                                                     as form_type,
        filer_state,
        cast(null as string)                                                                        as doing_business_as_name,

        -- Filing indicators
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990EZ.AmendedReturnInd'), cast(is_amended as string))") }} as amended_return_ind,
        {{ irs_bool("get_json_object(return_data, '$.IRS990EZ.AddressChangeInd')") }}              as address_change_ind,

        -- Part I Revenue (Lines 1-9)
        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.ContributionsGiftsGrantsEtcAmt'),
            get_json_object(return_data, '$.IRS990EZ.ContriGiftsGrantsSimilarAmt')
        ) as double)                                                                                as cy_contributions_grants_amt,

        cast(get_json_object(return_data, '$.IRS990EZ.ProgramServiceRevenueAmt') as double)        as cy_program_service_revenue_amt,
        cast(get_json_object(return_data, '$.IRS990EZ.MembershipDuesAmt') as double)               as membership_dues_amt,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.InvestmentIncomeAmt'),
            get_json_object(return_data, '$.IRS990EZ.InvestmentIncome')
        ) as double)                                                                                as cy_investment_income_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.GrossSaleOfAssetsAmt'),
            get_json_object(return_data, '$.IRS990EZ.GrossAmountSoldAmt')
        ) as double)                                                                                as gross_sale_assets_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.GrossIncomeFromFundraisingAmt'),
            get_json_object(return_data, '$.IRS990EZ.GrossFundraisingAmt')
        ) as double)                                                                                as gross_income_fundraising_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.NetIncomeFromFundraisingAmt'),
            get_json_object(return_data, '$.IRS990EZ.NetFundraisingAmt')
        ) as double)                                                                                as net_income_fundraising_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.GrossSalesOfInventoryAmt'),
            get_json_object(return_data, '$.IRS990EZ.GrossSalesInventoryAmt')
        ) as double)                                                                                as gross_sales_inventory_amt,

        cast(get_json_object(return_data, '$.IRS990EZ.OtherRevenueTotalAmt') as double)            as cy_other_revenue_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.TotalRevenueAmt'),
            get_json_object(return_data, '$.IRS990EZ.CYTotalRevenueAmt'),
            get_json_object(return_data, '$.IRS990EZ.TotalRevenueCurrentYearAmt')
        ) as double)                                                                                as cy_total_revenue_amt,

        -- Part I Expenses (Lines 10-17)
        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.GrantsAndSimilarAmountsPaidAmt'),
            get_json_object(return_data, '$.IRS990EZ.GrantsAndSimilarAmt')
        ) as double)                                                                                as cy_grants_and_similar_paid_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.BenefitsPaidToOrForMembersAmt'),
            get_json_object(return_data, '$.IRS990EZ.BenefitsPaidMembersAmt')
        ) as double)                                                                                as cy_benefits_paid_to_members_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.SalariesOtherCompEmplBnftAmt'),
            get_json_object(return_data, '$.IRS990EZ.SalariesOtherCompensation'),
            get_json_object(return_data, '$.IRS990EZ.SalariesAndWages')
        ) as double)                                                                                as cy_salaries_comp_emp_bnft_paid_amt,

        cast(get_json_object(return_data, '$.IRS990EZ.OtherExpensesTotalAmt') as double)           as cy_other_expenses_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.TotalExpensesAmt'),
            get_json_object(return_data, '$.IRS990EZ.CYTotalExpensesAmt'),
            get_json_object(return_data, '$.IRS990EZ.TotalExpensesCurrentYearAmt')
        ) as double)                                                                                as cy_total_expenses_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.ExcessOrDeficitForYearAmt'),
            get_json_object(return_data, '$.IRS990EZ.CYRevenuesLessExpensesAmt')
        ) as double)                                                                                as cy_revenues_less_expenses_amt,

        -- Part II Balance Sheet (Column B = EOY)
        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.Form990TotalAssetsGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990EZ.TotalAssetsEOYAmt'),
            get_json_object(return_data, '$.IRS990EZ.TotalAssetsEndOfYearAmt'),
            get_json_object(return_data, '$.IRS990EZ.TotalAssets')
        ) as double)                                                                                as total_assets_eoy_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.SumOfTotalLiabilitiesGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990EZ.TotalLiabilitiesEOYAmt'),
            get_json_object(return_data, '$.IRS990EZ.TotalLiabilitiesEndOfYearAmt'),
            get_json_object(return_data, '$.IRS990EZ.TotalLiabilities')
        ) as double)                                                                                as total_liabilities_eoy_amt,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.NetAssetsOrFundBalancesGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990EZ.NetAssetsOrFundBalancesEOYAmt'),
            get_json_object(return_data, '$.IRS990EZ.NetAssetsOrFundBalances')
        ) as double)                                                                                as net_assets_or_fund_balances_eoy_amt,

        -- Part III — program service accomplishments
        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.PrimaryExemptPurposeTxt'),
            get_json_object(return_data, '$.IRS990EZ.PrimaryExemptPurpose')
        ) as string)                                                                                as activity_or_mission_desc,

        cast(coalesce(
            get_json_object(return_data, '$.IRS990EZ.TotalProgramServiceExpensesAmt'),
            get_json_object(return_data, '$.IRS990EZ.StatementOfProgramSrvcAccompGrp.ProgramServiceExpensesAmt')
        ) as double)                                                                                as part3_total_program_service_expenses_amt,

        -- Schedule presence flags
        get_json_object(return_data, '$.IRS990ScheduleA') is not null                            as schedule_a_present,
        get_json_object(return_data, '$.IRS990ScheduleB') is not null                            as schedule_b_present,
        get_json_object(return_data, '$.IRS990ScheduleC') is not null                            as schedule_c_present,
        get_json_object(return_data, '$.IRS990ScheduleD') is not null                            as schedule_d_present,
        get_json_object(return_data, '$.IRS990ScheduleE') is not null                            as schedule_e_present,
        get_json_object(return_data, '$.IRS990ScheduleF') is not null                            as schedule_f_present,
        get_json_object(return_data, '$.IRS990ScheduleG') is not null                            as schedule_g_present,
        get_json_object(return_data, '$.IRS990ScheduleH') is not null                            as schedule_h_present,
        get_json_object(return_data, '$.IRS990ScheduleI') is not null                            as schedule_i_present,
        get_json_object(return_data, '$.IRS990ScheduleJ') is not null                            as schedule_j_present,
        get_json_object(return_data, '$.IRS990ScheduleK') is not null                            as schedule_k_present,
        get_json_object(return_data, '$.IRS990ScheduleL') is not null                            as schedule_l_present,
        get_json_object(return_data, '$.IRS990ScheduleM') is not null                            as schedule_m_present,
        get_json_object(return_data, '$.IRS990ScheduleN') is not null                            as schedule_n_present,
        get_json_object(return_data, '$.IRS990ScheduleO') is not null                            as schedule_o_present,
        get_json_object(return_data, '$.IRS990ScheduleR') is not null                            as schedule_r_present,

        -- Audit trailer
        _source_file,
        _ingested_at                                                                                as _bronze_ingested_at,
        _run_id,
        _schema_version                                                                             as _bronze_schema_version,
        current_timestamp()                                                                         as _silver_processed_at

    from source
)

select * from renamed
