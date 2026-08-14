{{ config(materialized='view') }}

with source as (
    select * from {{ source('bronze', 'form_990_raw') }}
),

renamed as (
    select
        -- Identifiers
        ein,
        coalesce(
            organization_name,
            get_json_object(return_data, '$.IRS990.BusinessName.BusinessNameLine1Txt')
        )                                                                                           as organization_name,
        get_json_object(return_data, '$.IRS990.DoingBusinessAsName.BusinessNameLine1Txt')           as doing_business_as_name,
        cast(tax_year as int)                                                                       as tax_year,
        cast(tax_period_begin as date)                                                              as tax_period_begin,
        cast(tax_period_end as date)                                                                as tax_period_end,
        return_type_cd,
        return_version,
        cast(return_ts as timestamp)                                                                as _return_timestamp,
        cast('990' as string)                                                                       as form_type,
        filer_state,

        -- Filing indicators
        {{ irs_bool("get_json_object(return_data, '$.IRS990.AddressChangeInd')") }}                as address_change_ind,
        {{ irs_bool("coalesce(get_json_object(return_data, '$.IRS990.AmendedReturnInd'), cast(is_amended as string))") }} as amended_return_ind,

        -- Receipts
        cast(get_json_object(return_data, '$.IRS990.GrossReceiptsAmt') as double)                  as gross_receipts_amt,

        -- Governance
        cast(get_json_object(return_data, '$.IRS990.VotingMembersGoverningBodyCnt') as int)        as voting_members_governing_body_cnt,
        cast(get_json_object(return_data, '$.IRS990.VotingMembersIndependentCnt') as int)          as voting_members_independent_cnt,
        cast(get_json_object(return_data, '$.IRS990.TotalEmployeeCnt') as int)                     as total_employee_cnt,
        cast(get_json_object(return_data, '$.IRS990.TotalVolunteersCnt') as int)                   as total_volunteers_cnt,

        -- Current-year revenue (Part I)
        cast(get_json_object(return_data, '$.IRS990.CYContributionsGrantsAmt') as double)          as cy_contributions_grants_amt,
        cast(get_json_object(return_data, '$.IRS990.CYProgramServiceRevenueAmt') as double)        as cy_program_service_revenue_amt,
        cast(get_json_object(return_data, '$.IRS990.CYInvestmentIncomeAmt') as double)             as cy_investment_income_amt,
        cast(get_json_object(return_data, '$.IRS990.CYOtherRevenueAmt') as double)                 as cy_other_revenue_amt,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.CYTotalRevenueAmt'),
            get_json_object(return_data, '$.IRS990.TotalRevenueGrp.TotalRevenueColumnAmt')
        ) as double)                                                                                as cy_total_revenue_amt,

        -- Current-year expenses (Part I)
        cast(get_json_object(return_data, '$.IRS990.CYGrantsAndSimilarPaidAmt') as double)         as cy_grants_and_similar_paid_amt,
        cast(get_json_object(return_data, '$.IRS990.CYBenefitsPaidToMembersAmt') as double)        as cy_benefits_paid_to_members_amt,
        cast(get_json_object(return_data, '$.IRS990.CYSalariesCompEmpBnftPaidAmt') as double)      as cy_salaries_comp_emp_bnft_paid_amt,
        cast(get_json_object(return_data, '$.IRS990.CYTotalProfFndrsngExpnsAmt') as double)        as cy_total_prof_fndrsng_expns_amt,
        cast(get_json_object(return_data, '$.IRS990.CYTotalFundraisingExpenseAmt') as double)      as cy_total_fundraising_expense_amt,
        cast(get_json_object(return_data, '$.IRS990.CYOtherExpensesAmt') as double)                as cy_other_expenses_amt,
        cast(get_json_object(return_data, '$.IRS990.CYTotalExpensesAmt') as double)                  as cy_total_expenses_amt,
        cast(get_json_object(return_data, '$.IRS990.CYRevenuesLessExpensesAmt') as double)         as cy_revenues_less_expenses_amt,

        -- Balance sheet summary (Part X totals)
        cast(get_json_object(return_data, '$.IRS990.TotalAssetsBOYAmt') as double)                 as total_assets_boy_amt,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.TotalAssetsEOYAmt'),
            get_json_object(return_data, '$.IRS990.TotalAssetsGrp.EOYAmt')
        ) as double)                                                                                as total_assets_eoy_amt,
        cast(get_json_object(return_data, '$.IRS990.TotalLiabilitiesBOYAmt') as double)            as total_liabilities_boy_amt,
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.TotalLiabilitiesEOYAmt'),
            get_json_object(return_data, '$.IRS990.TotalLiabilitiesGrp.EOYAmt')
        ) as double)                                                                                as total_liabilities_eoy_amt,
        cast(get_json_object(return_data, '$.IRS990.NetAssetsOrFundBalancesBOYAmt') as double)     as net_assets_or_fund_balances_boy_amt,
        cast(get_json_object(return_data, '$.IRS990.NetAssetsOrFundBalancesEOYAmt') as double)     as net_assets_or_fund_balances_eoy_amt,

        -- Mission + accounting method
        cast(get_json_object(return_data, '$.IRS990.ActivityOrMissionDesc') as string)             as activity_or_mission_desc,
        {{ irs_bool("get_json_object(return_data, '$.IRS990.MethodOfAccountingCashInd')") }}       as method_accounting_cash_ind,
        {{ irs_bool("get_json_object(return_data, '$.IRS990.MethodOfAccountingAccrualInd')") }}    as method_accounting_accrual_ind,

        -- Schedule presence flags
        get_json_object(return_data, '$.IRS990ScheduleA') is not null                              as schedule_a_present,
        get_json_object(return_data, '$.IRS990ScheduleB') is not null                              as schedule_b_present,
        get_json_object(return_data, '$.IRS990ScheduleC') is not null                              as schedule_c_present,
        get_json_object(return_data, '$.IRS990ScheduleD') is not null                              as schedule_d_present,
        get_json_object(return_data, '$.IRS990ScheduleE') is not null                              as schedule_e_present,
        get_json_object(return_data, '$.IRS990ScheduleF') is not null                              as schedule_f_present,
        get_json_object(return_data, '$.IRS990ScheduleG') is not null                              as schedule_g_present,
        get_json_object(return_data, '$.IRS990ScheduleH') is not null                              as schedule_h_present,
        get_json_object(return_data, '$.IRS990ScheduleI') is not null                              as schedule_i_present,
        get_json_object(return_data, '$.IRS990ScheduleJ') is not null                              as schedule_j_present,
        get_json_object(return_data, '$.IRS990ScheduleK') is not null                              as schedule_k_present,
        get_json_object(return_data, '$.IRS990ScheduleL') is not null                              as schedule_l_present,
        get_json_object(return_data, '$.IRS990ScheduleM') is not null                              as schedule_m_present,
        get_json_object(return_data, '$.IRS990ScheduleN') is not null                              as schedule_n_present,
        get_json_object(return_data, '$.IRS990ScheduleO') is not null                              as schedule_o_present,
        get_json_object(return_data, '$.IRS990ScheduleR') is not null                              as schedule_r_present,

        -- Audit trailer
        _source_file,
        _ingested_at                                                                                as _bronze_ingested_at,
        _run_id,
        _schema_version                                                                             as _bronze_schema_version,
        current_timestamp()                                                                         as _silver_processed_at

    from source
)

select * from renamed
