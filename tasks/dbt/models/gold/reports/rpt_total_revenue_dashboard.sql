-- ============================================================================
-- rpt_total_revenue_dashboard 
-- ----------------------------------------------------------------------------
-- Total revenue per affiliate per tax year, with YoY %, rank within year,
-- and latest/5-year-window flags computed inline from MAX(tax_year) on
-- fact_filing.
--
-- Verbose naming convention (BI-facing): current_year_, prior_year_,
-- _amount, _percentage, _indicator.
--
-- Grain: 1 row per (ein × tax_year × form_type)
-- Source: fact_filing
-- ============================================================================
{{
    config(
        tags=['report', 'total_revenue_dashboard'],
        schema='gold'
    )
}}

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
        cy_total_revenue_amt AS current_year_total_revenue_amount,
        total_contributions_amt AS total_contributions_amount,
        cy_program_service_revenue_amt AS total_program_service_revenue_amount,
        government_grants_amt AS government_grants_amount,
        investment_income_amt AS investment_income_amount
    FROM {{ ref('fact_filing') }}
),

with_prior AS (
    SELECT
        b.*,
        LAG(current_year_total_revenue_amount)
            OVER (PARTITION BY ein ORDER BY tax_year)
            AS prior_year_total_revenue_amount
    FROM base b
),

max_year AS (
    SELECT MAX(tax_year) AS max_tax_year FROM base
)

SELECT
    -- Identity
    w.affiliate_key,
    w.ein,
    w.hfhi_partner_id,
    w.hfhi_account_name,
    w.affiliate_name,
    w.affiliate_state,
    w.is_hfhi_affiliate,
    w.form_type,
    w.tax_year,

    -- Revenue metrics
    w.current_year_total_revenue_amount,
    w.total_contributions_amount,
    w.total_program_service_revenue_amount,
    w.government_grants_amount,
    w.investment_income_amount,

    -- Year-over-year deltas
    w.prior_year_total_revenue_amount,
    (w.current_year_total_revenue_amount - w.prior_year_total_revenue_amount)
        AS yoy_revenue_change_amount,
    {{ yoy_pct('w.current_year_total_revenue_amount',
               'w.prior_year_total_revenue_amount') }}
        AS yoy_revenue_change_percentage,

    -- Rankings
    DENSE_RANK() OVER (
        PARTITION BY w.tax_year
        ORDER BY w.current_year_total_revenue_amount DESC NULLS LAST
    ) AS revenue_rank_year,
    DENSE_RANK() OVER (
        PARTITION BY w.tax_year, w.affiliate_state
        ORDER BY w.current_year_total_revenue_amount DESC NULLS LAST
    ) AS revenue_rank_year_state,

    -- Date helpers + audit
    CASE WHEN w.tax_year = MAX(w.tax_year) OVER (PARTITION BY w.ein)
         THEN TRUE ELSE FALSE END
        AS is_latest_year_indicator,
    CASE WHEN w.tax_year = m.max_tax_year THEN TRUE ELSE FALSE END
        AS is_global_latest_year_indicator,
    CASE WHEN w.tax_year >= m.max_tax_year - 4 THEN TRUE ELSE FALSE END
        AS in_5yr_window_indicator,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM with_prior w
CROSS JOIN max_year m