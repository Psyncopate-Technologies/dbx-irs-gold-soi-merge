-- ============================================================================
-- rpt_revenue_expense_sidebyside — (Side-by-side Rev vs Exp)
-- ----------------------------------------------------------------------------
-- Wide format: all Part I L8-L19 lines + state and national peer aggregates
-- (HFHI affiliates only). One row per (affiliate × year). Powers waterfall
-- and side-by-side comparison visualizations.
--
-- Source: fact_filing
-- Grain: ein × tax_year × form_type
-- Note: peer aggregates are computed from HFHI affiliates only (filter
-- is_hfhi_affiliate = TRUE) but emitted on every row regardless of  is_hfhi_affiliate.
-- ============================================================================

WITH base AS (
    SELECT
        affiliate_key,
        ein,
        tax_year,
        form_type,
        is_hfhi_affiliate,
        hfhi_partner_id,
        hfhi_account_name,
        affiliate_name,
        affiliate_state,
        -- Revenue lines (Part I L8-L12)
        cy_contributions_grants_amt AS contributions_and_grants_amount,
        cy_program_service_revenue_amt AS program_service_revenue_amount,
        cy_investment_income_amt AS investment_income_amount,
        ABS(cy_other_revenue_amt)  AS other_revenue_amount,
        cy_other_revenue_amt < 0   AS is_other_revenue_negative,
        cy_total_revenue_amt AS current_year_total_revenue_amount,
        -- Expense lines (Part I L13-L18)
        cy_grants_and_similar_paid_amt AS grants_paid_amount,
        cy_benefits_paid_to_members_amt AS benefits_to_members_amount,
        cy_salaries_comp_emp_bnft_paid_amt AS salaries_and_benefits_amount,
        cy_total_prof_fndrsng_expns_amt AS professional_fundraising_fees_amount,
        cy_total_fundraising_expense_amt AS total_fundraising_expense_amount,
        cy_other_expenses_amt AS other_expenses_amount,
        cy_total_expenses_amt AS current_year_total_expenses_amount,
        -- Net
        cy_revenues_less_expenses_amt AS net_revenue_amount
    FROM {{ ref('fact_filing') }}
),

hfhi_peer_data AS (
    -- Restrict the peer-aggregate computation universe to HFHI affiliates
    SELECT
        tax_year,
        affiliate_state,
        current_year_total_revenue_amount,
        current_year_total_expenses_amount
    FROM base
    WHERE is_hfhi_affiliate = TRUE
),

state_peers AS (
    SELECT
        tax_year,
        affiliate_state,
        COUNT(*) AS state_affiliate_count,
        AVG(current_year_total_revenue_amount) AS state_avg_total_revenue_amount,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY current_year_total_revenue_amount)
            AS state_median_total_revenue_amount,
        AVG(current_year_total_expenses_amount) AS state_avg_total_expenses_amount
    FROM hfhi_peer_data
    GROUP BY tax_year, affiliate_state
),

national_peers AS (
    SELECT
        tax_year,
        COUNT(*) AS national_affiliate_count,
        AVG(current_year_total_revenue_amount) AS national_avg_total_revenue_amount,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY current_year_total_revenue_amount)
            AS national_median_total_revenue_amount,
        AVG(current_year_total_expenses_amount) AS national_avg_total_expenses_amount
    FROM hfhi_peer_data
    GROUP BY tax_year
),

max_year AS (
    SELECT MAX(tax_year) AS max_tax_year FROM base
)

SELECT
    -- Identity
    b.affiliate_key,
    b.ein,
    b.hfhi_partner_id,
    b.hfhi_account_name,
    b.affiliate_name,
    b.affiliate_state,
    b.is_hfhi_affiliate,
    b.form_type,
    b.tax_year,
    -- Revenue lines
    b.contributions_and_grants_amount,
    b.program_service_revenue_amount,
    b.investment_income_amount,
    b.other_revenue_amount,
    b.is_other_revenue_negative,
    b.current_year_total_revenue_amount,
    -- Expense lines
    b.grants_paid_amount,
    b.benefits_to_members_amount,
    b.salaries_and_benefits_amount,
    b.professional_fundraising_fees_amount,
    b.total_fundraising_expense_amount,
    b.other_expenses_amount,
    b.current_year_total_expenses_amount,
    -- Net + ratios
    b.net_revenue_amount,
    {{ safe_divide('b.net_revenue_amount',
                   'b.current_year_total_revenue_amount') }} * 100
        AS operating_margin_percentage,
    -- State peer aggregates (HFHI only)
    sp.state_affiliate_count,
    sp.state_avg_total_revenue_amount,
    sp.state_median_total_revenue_amount,
    sp.state_avg_total_expenses_amount,
    -- National peer aggregates (HFHI only)
    np.national_affiliate_count,
    np.national_avg_total_revenue_amount,
    np.national_median_total_revenue_amount,
    np.national_avg_total_expenses_amount,
    -- Date helpers + audit
    CASE WHEN b.tax_year = MAX(b.tax_year) OVER (PARTITION BY b.ein)
         THEN TRUE ELSE FALSE END
        AS is_latest_year_indicator,
    CASE WHEN b.tax_year = m.max_tax_year THEN TRUE ELSE FALSE END
        AS is_global_latest_year_indicator,
    CASE WHEN b.tax_year >= m.max_tax_year - 4 THEN TRUE ELSE FALSE END
        AS in_5yr_window_indicator,
    CURRENT_TIMESTAMP() AS _gold_processed_at
FROM base b
LEFT JOIN state_peers sp 
ON b.tax_year = sp.tax_year 
AND b.affiliate_state = sp.affiliate_state
LEFT JOIN national_peers np 
ON b.tax_year = np.tax_year
CROSS JOIN max_year m