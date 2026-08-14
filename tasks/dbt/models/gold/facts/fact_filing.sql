-- ============================================================================
-- fact_filing 
-- ----------------------------------------------------------------------------
-- One row per (ein × tax_year × form_type). The flagship Gold fact every
-- rpt_* dashboard sources from. Carries:
--   * Identity + period
--   * 5-column enrichment passthrough (is_hfhi_affiliate, hfhi_partner_id,
--     hfhi_account_name, affiliate_name, affiliate_state)
--   * Part I rollups (revenue, expenses, net assets totals)
--   * 16 sched_*_present indicator flags
--   * Part VIII revenue headlines (line 1e government grants, line 12 total)
--   * Part IX functional expense 4 totals
--   * Part X balance sheet EOY line-level detail (~30 cols — absorbed from
--     the retired fact_filing_balance_sheet in May 2026 fact consolidation)
--   * Financial health indicator ratios — program_expense_ratio and
--     liabilities_to_assets_ratio (added May 2026 per Melissa spec). Form-
--     aware CASE expressions so 990-EZ rows are populated from Part III L32
--     / Part II L25-L26, while 990 rows use Part IX L25B / Part X L16-L26.
--
-- Silver column dependencies for the health indicator ratios:
--   990 filers:
--     - cy_total_expenses_amt                  (Part I L18 — denom of program ratio)
--     - total_functional_expenses_prog_amt     (Part IX L25B — numer of program ratio)
--     - part10_total_assets_eoy_amt            (Part X L16  — denom of liab/assets ratio)
--     - part10_total_liabilities_eoy_amt       (Part X L26  — numer of liab/assets ratio)
--   990-EZ filers:
--     - cy_total_expenses_amt                  (Part I L17 — denom of program ratio)
--     - part3_total_program_service_expenses_amt  (Part III L32 — numer of program ratio)
--     - total_assets_eoy_amt             (Part II L25 — denom of liab/assets ratio)
--     - total_liabilities_eoy_amt        (Part II L26 — numer of liab/assets ratio)
-- Reads from:
--   * enr_affiliate_financial_summary (Silver)
--   * dim_affiliate (to conform affiliate_key)
--
-- Materialization: table (inherited — full refresh on every Gold build)
-- This is correct even though Silver enriched models are incremental —
-- the fact reads the full enriched table each run, so amended/restated
-- Silver rows propagate correctly.
--
-- ============================================================================
{{ 
    config(
        tags=['gold', 'fact', 'filing'],
        schema='gold'
    )
}}

WITH src AS (
    SELECT * FROM {{ source('soi_silver', 'enr_financial_summary') }}
),

aff AS (
    SELECT affiliate_key, ein
    FROM {{ ref('dim_affiliate') }}
)

SELECT
    -- Conformed dimension key
    a.affiliate_key,

    -- Identity (natural key for the grain)
    s.ein,
    s.tax_year,
    s.form_type,

    -- Enrichment passthrough (5-col standard)
    s.is_hfhi_affiliate,
    s.hfhi_partner_id,
    s.hfhi_account_name,
    s.affiliate_name,
    s.affiliate_state,  
    s.organization_name,
    s.doing_business_as_name,
    s.tax_period_begin,
    s.tax_period_end,
    s.return_type_cd,
    s.return_version,
    s.filer_state,
    s.amended_return_ind,
    s.total_employee_cnt,
    s.cy_contributions_grants_amt,
    s.cy_program_service_revenue_amt,
    s.cy_investment_income_amt,
    s.cy_other_revenue_amt,
    s.cy_total_revenue_amt,
    s.cy_grants_and_similar_paid_amt,
    s.cy_benefits_paid_to_members_amt,
    s.cy_salaries_comp_emp_bnft_paid_amt,
    s.cy_total_prof_fndrsng_expns_amt,
    s.cy_total_fundraising_expense_amt,
    s.cy_other_expenses_amt,
    s.cy_total_expenses_amt,
    s.cy_revenues_less_expenses_amt,
    s.government_grants_amt,
    s.total_contributions_amt,
    s.total_program_service_revenue_amt,
    s.investment_income_amt,
    s.net_rental_income_loss_amt,
    s.net_gain_loss_sale_of_assets_amt,
    s.net_income_fundraising_events_amt,
    s.net_income_gaming_amt,
    s.total_revenue_column_amt,
    s.total_functional_expenses_total_amt,
    s.total_functional_expenses_prog_amt,
    s.total_functional_expenses_mg_amt,
    s.total_functional_expenses_fr_amt,
    s.cash_non_interest_bearing_eoy_amt,
    s.savings_and_temp_cash_eoy_amt,
    s.pledges_and_grants_receivable_eoy_amt,
    s.accounts_receivable_eoy_amt,
    s.receivables_from_officers_eoy_amt,
    s.rcvbl_from_disqualified_prsn_eoy_amt,
    s.oth_notes_loans_receivable_eoy_amt,
    s.inventories_sale_or_use_eoy_amt,
    s.prepaid_expenses_deferred_eoy_amt,
    s.land_bldg_equip_net_eoy_amt,
    s.investments_pub_traded_sec_eoy_amt,
    s.investments_other_securities_eoy_amt,
    s.investments_program_related_eoy_amt,
    s.intangible_assets_eoy_amt,
    s.other_assets_total_eoy_amt,
    s.part10_total_assets_eoy_amt,
    s.accounts_payable_accrued_eoy_amt,
    s.grants_payable_eoy_amt,
    s.deferred_revenue_eoy_amt,
    s.tax_exempt_bond_liab_eoy_amt,
    s.escrow_account_liab_eoy_amt,
    s.loans_from_officers_eoy_amt,
    s.mortg_notes_secured_eoy_amt,
    s.unsecured_notes_loans_eoy_amt,
    s.other_liabilities_eoy_amt,
    s.part10_total_liabilities_eoy_amt,
    s.net_assets_no_donor_rest_eoy_amt,
    s.net_assets_donor_rest_eoy_amt,
    s.cap_stk_tr_prin_current_funds_eoy_amt,
    s.paid_in_cap_surplus_eoy_amt,
    s.retained_earnings_eoy_amt,
    s.total_net_assets_fund_balance_eoy_amt,
    s.total_liab_net_assets_eoy_amt,
    -- ------------------------------------------------------------------------
    -- Financial health indicator ratios (form-aware)
    -- Computed once here so every rpt_* surfaces identical values; classifier
    -- macros (program_expense_classifier, liabilities_to_assets_classifier)
    -- consume these ratio columns directly.
    -- ------------------------------------------------------------------------
    CASE
        WHEN s.form_type = '990'
             AND s.cy_total_expenses_amt > 0
            THEN s.total_functional_expenses_prog_amt
                 / s.cy_total_expenses_amt
        WHEN s.form_type = '990EZ'
             AND s.cy_total_expenses_amt > 0
            THEN s.part3_total_program_service_expenses_amt
                 / s.cy_total_expenses_amt
        ELSE NULL
    END AS program_expense_ratio,

    CASE
        WHEN s.form_type = '990'
             AND s.part10_total_assets_eoy_amt > 0
            THEN s.part10_total_liabilities_eoy_amt
                 / s.part10_total_assets_eoy_amt
        WHEN s.form_type = '990EZ'
             AND s.total_assets_eoy_amt > 0
            THEN s.total_liabilities_eoy_amt
                 / s.total_assets_eoy_amt
        ELSE NULL
    END AS liabilities_to_assets_ratio,
    s.schedule_a_present,
    s.schedule_b_present,
    s.schedule_c_present,
    s.schedule_d_present,
    s.schedule_e_present,
    s.schedule_f_present,
    s.schedule_g_present,
    s.schedule_h_present,
    s.schedule_i_present,
    s.schedule_j_present,
    s.schedule_k_present,
    s.schedule_l_present,
    s.schedule_m_present,
    s.schedule_n_present,
    s.schedule_o_present,
    s.schedule_r_present,
    -- Audit trailer 
    s._source_file,
    s._bronze_ingested_at,
    s._run_id,
    s._bronze_schema_version,
    s._silver_processed_at,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM src s
LEFT JOIN aff a ON s.ein = a.ein