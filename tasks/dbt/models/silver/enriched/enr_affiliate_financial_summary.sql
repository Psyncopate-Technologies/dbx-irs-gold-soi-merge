{{
    config(
        materialized = 'table',
        schema       = 'silver',
    )
}}

with filing as (

    select
        ein,
        organization_name,
        affiliate_name,
        doing_business_as_name,
        tax_year,
        tax_period_begin,
        tax_period_end,
        return_type_cd,
        return_version,
        form_type,
        filer_state,
        amended_return_ind,
        hfhi_partner_id,
        hfhi_account_name,
        affiliate_city,
        affiliate_state,
        is_hfhi_affiliate,
        total_employee_cnt,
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
    from {{ ref('enr_affiliate_filing') }}

),

revenue as (

    select r.*
    from {{ ref('stg_form990_revenue') }} r
    inner join {{ ref('int_filing_dedup') }} d
        on  r.ein          = d.ein
        and r.tax_year     = d.tax_year
        and r.form_type    = d.form_type
        and r._source_file = d._source_file

),

expense as (

    select e.*
    from {{ ref('stg_form990_expense') }} e
    inner join {{ ref('int_filing_dedup') }} d
        on  e.ein          = d.ein
        and e.tax_year     = d.tax_year
        and e.form_type    = d.form_type
        and e._source_file = d._source_file

),

balance_sheet as (

    select b.*
    from {{ ref('stg_form990_balance_sheet') }} b
    inner join {{ ref('int_filing_dedup') }} d
        on  b.ein          = d.ein
        and b.tax_year     = d.tax_year
        and b.form_type    = d.form_type
        and b._source_file = d._source_file

),

ez_filing as (

    select ez.*
    from {{ ref('stg_form990ez_filing') }} ez
    inner join {{ ref('int_filing_dedup') }} d
        on  ez.ein          = d.ein
        and ez.tax_year     = d.tax_year
        and ez.form_type    = d.form_type
        and ez._source_file = d._source_file

),

joined as (

    select
        -- Identity + header
        f.ein,
        f.organization_name,
        f.affiliate_name,
        f.doing_business_as_name,
        f.tax_year,
        f.tax_period_begin,
        f.tax_period_end,
        f.return_type_cd,
        f.return_version,
        f.form_type,
        f.filer_state,
        f.amended_return_ind,

        -- Affiliate
        f.hfhi_partner_id,
        f.hfhi_account_name,
        f.affiliate_city,
        f.affiliate_state,
        f.is_hfhi_affiliate,

        -- Part I rollups (from filing spine)
        f.total_employee_cnt,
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

        -- Part VIII — revenue detail
        r.government_grants_amt,
        r.total_contributions_amt,
        r.total_program_service_revenue_amt,
        r.investment_income_amt,
        r.net_rental_income_loss_amt,
        r.net_gain_loss_sale_of_assets_amt,
        r.net_income_fundraising_events_amt,
        r.net_income_gaming_amt,
        r.total_revenue_column_amt,

        -- Part IX — functional expenses
        e.total_functional_expenses_total_amt,
        e.total_functional_expenses_prog_amt,
        e.total_functional_expenses_mg_amt,
        e.total_functional_expenses_fr_amt,

        -- Part X — balance sheet EOY
        b.cash_non_interest_bearing_eoy_amt,
        b.savings_and_temp_cash_eoy_amt,
        b.pledges_and_grants_receivable_eoy_amt,
        b.accounts_receivable_eoy_amt,
        b.receivables_from_officers_eoy_amt,
        b.rcvbl_from_disqualified_prsn_eoy_amt,
        b.oth_notes_loans_receivable_eoy_amt,
        b.inventories_sale_or_use_eoy_amt,
        b.prepaid_expenses_deferred_eoy_amt,
        b.land_bldg_equip_net_eoy_amt,
        b.investments_pub_traded_sec_eoy_amt,
        b.investments_other_securities_eoy_amt,
        b.investments_program_related_eoy_amt,
        b.intangible_assets_eoy_amt,
        b.other_assets_total_eoy_amt,
        b.total_assets_eoy_amt          as part10_total_assets_eoy_amt,
        b.accounts_payable_accrued_eoy_amt,
        b.grants_payable_eoy_amt,
        b.deferred_revenue_eoy_amt,
        b.tax_exempt_bond_liab_eoy_amt,
        b.escrow_account_liab_eoy_amt,
        b.loans_from_officers_eoy_amt,
        b.mortg_notes_secured_eoy_amt,
        b.unsecured_notes_loans_eoy_amt,
        b.other_liabilities_eoy_amt,
        b.total_liabilities_eoy_amt     as part10_total_liabilities_eoy_amt,
        b.net_assets_no_donor_rest_eoy_amt,
        b.net_assets_donor_rest_eoy_amt,
        b.cap_stk_tr_prin_current_funds_eoy_amt,
        b.paid_in_cap_surplus_eoy_amt,
        b.retained_earnings_eoy_amt,
        b.total_net_assets_fund_balance_eoy_amt,
        b.total_liab_net_assets_eoy_amt,

        -- 990-EZ specific columns (NULL for 990 filers)
        ez.part3_total_program_service_expenses_amt,
        ez.total_assets_eoy_amt,
        ez.total_liabilities_eoy_amt,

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

        -- Audit trailer
        f._source_file,
        f._bronze_ingested_at,
        f._run_id,
        f._bronze_schema_version,
        current_timestamp()             as _silver_processed_at

    from filing f
    left join revenue       r  on f.ein = r.ein  and f.tax_year = r.tax_year  and f.form_type = r.form_type
    left join expense       e  on f.ein = e.ein  and f.tax_year = e.tax_year  and f.form_type = e.form_type
    left join balance_sheet b  on f.ein = b.ein  and f.tax_year = b.tax_year  and f.form_type = b.form_type
    left join ez_filing     ez on f.ein = ez.ein and f.tax_year = ez.tax_year and f.form_type = ez.form_type

)

select * from joined
