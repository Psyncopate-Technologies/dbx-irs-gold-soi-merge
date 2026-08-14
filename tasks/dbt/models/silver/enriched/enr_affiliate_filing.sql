{{
    config(
        materialized = 'table',
        schema       = 'silver',
        post_hook    = ["{{ update_lineage_silver_status() }}"],
    )
}}

with form990 as (

    select
        ein,
        organization_name,
        doing_business_as_name,
        tax_year,
        tax_period_begin,
        tax_period_end,
        return_type_cd,
        return_version,
        form_type,
        filer_state,
        amended_return_ind,
        address_change_ind,
        activity_or_mission_desc,
        gross_receipts_amt,
        voting_members_governing_body_cnt,
        voting_members_independent_cnt,
        total_employee_cnt,
        total_volunteers_cnt,
        cy_contributions_grants_amt,
        cy_program_service_revenue_amt,
        cy_investment_income_amt,
        cy_other_revenue_amt,
        cy_total_revenue_amt,
        cy_grants_and_similar_paid_amt,
        cy_benefits_paid_to_members_amt,
        cy_salaries_comp_emp_bnft_paid_amt,
        cy_total_prof_fndrsng_expns_amt,
        cy_total_fundraising_expense_amt,
        cy_other_expenses_amt,
        cy_total_expenses_amt,
        cy_revenues_less_expenses_amt,
        total_assets_boy_amt,
        total_assets_eoy_amt,
        total_liabilities_boy_amt,
        total_liabilities_eoy_amt,
        net_assets_or_fund_balances_boy_amt,
        net_assets_or_fund_balances_eoy_amt,
        schedule_a_present,
        schedule_b_present,
        schedule_c_present,
        schedule_d_present,
        schedule_e_present,
        schedule_f_present,
        schedule_g_present,
        schedule_h_present,
        schedule_i_present,
        schedule_j_present,
        schedule_k_present,
        schedule_l_present,
        schedule_m_present,
        schedule_n_present,
        schedule_o_present,
        schedule_r_present,
        _source_file,
        _bronze_ingested_at,
        _run_id,
        _bronze_schema_version
    from {{ ref('stg_form990_filing') }}

),

form990ez as (

    select
        ein,
        organization_name,
        doing_business_as_name,
        tax_year,
        tax_period_begin,
        tax_period_end,
        return_type_cd,
        return_version,
        form_type,
        filer_state,
        amended_return_ind,
        address_change_ind,
        activity_or_mission_desc,
        cast(null as double)    as gross_receipts_amt,
        cast(null as int)       as voting_members_governing_body_cnt,
        cast(null as int)       as voting_members_independent_cnt,
        cast(null as int)       as total_employee_cnt,
        cast(null as int)       as total_volunteers_cnt,
        cy_contributions_grants_amt,
        cy_program_service_revenue_amt,
        cy_investment_income_amt,
        cy_other_revenue_amt,
        cy_total_revenue_amt,
        cy_grants_and_similar_paid_amt,
        cy_benefits_paid_to_members_amt,
        cy_salaries_comp_emp_bnft_paid_amt,
        cast(null as double)    as cy_total_prof_fndrsng_expns_amt,
        cast(null as double)    as cy_total_fundraising_expense_amt,
        cy_other_expenses_amt,
        cy_total_expenses_amt,
        cy_revenues_less_expenses_amt,
        cast(null as double)    as total_assets_boy_amt,
        total_assets_eoy_amt,
        cast(null as double)    as total_liabilities_boy_amt,
        total_liabilities_eoy_amt,
        cast(null as double)    as net_assets_or_fund_balances_boy_amt,
        net_assets_or_fund_balances_eoy_amt,
        schedule_a_present,
        schedule_b_present,
        schedule_c_present,
        schedule_d_present,
        schedule_e_present,
        schedule_f_present,
        schedule_g_present,
        schedule_h_present,
        schedule_i_present,
        schedule_j_present,
        schedule_k_present,
        schedule_l_present,
        schedule_m_present,
        schedule_n_present,
        schedule_o_present,
        schedule_r_present,
        _source_file,
        _bronze_ingested_at,
        _run_id,
        _bronze_schema_version
    from {{ ref('stg_form990ez_filing') }}

),

all_filings as (
    select * from form990
    union all
    select * from form990ez
),

deduped as (

    select f.*
    from all_filings f
    inner join {{ ref('int_filing_dedup') }} d
        on  f.ein          = d.ein
        and f.tax_year     = d.tax_year
        and f.form_type    = d.form_type
        and f._source_file = d._source_file

),

enriched as (

    select
        f.ein,
        f.organization_name,
        a.affiliate_name,
        f.doing_business_as_name,
        f.tax_year,
        f.tax_period_begin,
        f.tax_period_end,
        f.return_type_cd,
        f.return_version,
        f.form_type,
        f.filer_state,
        f.amended_return_ind,
        f.address_change_ind,
        f.activity_or_mission_desc,
        f.gross_receipts_amt,
        f.voting_members_governing_body_cnt,
        f.voting_members_independent_cnt,
        f.total_employee_cnt,
        f.total_volunteers_cnt,
        f.cy_contributions_grants_amt,
        f.cy_program_service_revenue_amt,
        f.cy_investment_income_amt,
        f.cy_other_revenue_amt,
        f.cy_total_revenue_amt,
        f.cy_grants_and_similar_paid_amt,
        f.cy_benefits_paid_to_members_amt,
        f.cy_salaries_comp_emp_bnft_paid_amt,
        f.cy_total_prof_fndrsng_expns_amt,
        f.cy_total_fundraising_expense_amt,
        f.cy_other_expenses_amt,
        f.cy_total_expenses_amt,
        f.cy_revenues_less_expenses_amt,
        f.total_assets_boy_amt,
        f.total_assets_eoy_amt,
        f.total_liabilities_boy_amt,
        f.total_liabilities_eoy_amt,
        f.net_assets_or_fund_balances_boy_amt,
        f.net_assets_or_fund_balances_eoy_amt,
        f.schedule_a_present,
        f.schedule_b_present,
        f.schedule_c_present,
        f.schedule_d_present,
        f.schedule_e_present,
        f.schedule_f_present,
        f.schedule_g_present,
        f.schedule_h_present,
        f.schedule_i_present,
        f.schedule_j_present,
        f.schedule_k_present,
        f.schedule_l_present,
        f.schedule_m_present,
        f.schedule_n_present,
        f.schedule_o_present,
        f.schedule_r_present,

        -- Affiliate enrichment
        a.hfhi_partner_id,
        cast(null as string)            as hfhi_account_name,
        cast(null as string)            as affiliate_city,
        a.affiliate_state,
        (a.affiliate_ein is not null)   as is_hfhi_affiliate,

        -- Audit trailer
        f._source_file,
        f._bronze_ingested_at,
        f._run_id,
        f._bronze_schema_version,
        current_timestamp()             as _silver_processed_at

    from deduped f
    left join {{ ref('stg_master_affiliates') }} a on f.ein = a.affiliate_ein

)

select * from enriched
