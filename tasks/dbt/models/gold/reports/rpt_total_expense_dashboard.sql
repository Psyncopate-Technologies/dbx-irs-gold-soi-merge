-- ============================================================================
-- rpt_total_expense_dashboard 
-- ----------------------------------------------------------------------------
-- One row per (affiliate × tax_year × form_type). Carries total expenses
-- + Part IX functional expense breakdown (program/management/fundraising)
-- + composition ratios (each function's % of total) + YoY deltas + ranks.
--
-- Source: fact_filing
-- Grain: ein × tax_year × form_type
-- Notes: Part IX detail is 990-only. Composition ratios will be NULL for
-- 990-EZ filers via safe_divide.
-- ============================================================================
{{ 
    config(
        tags=['report', 'total_expense_dashboard'],
        schema='gold'
    )
}}

-- expense_composition_quality (computed in `validated` CTE) gates the three composition
-- percentage columns — they return NULL unless quality = 'ok':
--   no_total                — total_functional_expenses_total_amount is NULL or zero
--   negative_breakdown      — any breakdown amount is negative
--   breakdowns_missing      — all three breakdown fields are NULL or zero
--   breakdowns_exceed_total — breakdown sum > total × 1.005
--   ok                      — breakdown sum within ±0.5% of total
--   breakdowns_partial      — some breakdowns populated but sum outside ±0.5% tolerance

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
        cy_total_expenses_amt AS current_year_total_expenses_amount,
        total_functional_expenses_total_amt AS total_functional_expenses_total_amount,
        total_functional_expenses_prog_amt AS total_functional_expenses_program_amount,
        total_functional_expenses_mg_amt AS total_functional_expenses_management_general_amount,
        total_functional_expenses_fr_amt AS total_functional_expenses_fundraising_amount
    FROM {{ ref('fact_filing') }}
),

with_prior AS (
    SELECT
        b.*,
        LAG(current_year_total_expenses_amount)
            OVER (PARTITION BY ein ORDER BY tax_year)
            AS prior_year_total_expenses_amount
    FROM base b
),

validated AS (
    SELECT
        w.*,
        CASE
            WHEN w.total_functional_expenses_total_amount IS NULL
              OR w.total_functional_expenses_total_amount = 0
                THEN 'no_total'
            WHEN w.total_functional_expenses_program_amount < 0
              OR w.total_functional_expenses_management_general_amount < 0
              OR w.total_functional_expenses_fundraising_amount < 0
                THEN 'negative_breakdown'
            WHEN COALESCE(w.total_functional_expenses_program_amount, 0) = 0
             AND COALESCE(w.total_functional_expenses_management_general_amount, 0) = 0
             AND COALESCE(w.total_functional_expenses_fundraising_amount, 0) = 0
                THEN 'breakdowns_missing'
            WHEN (COALESCE(w.total_functional_expenses_program_amount, 0)
                + COALESCE(w.total_functional_expenses_management_general_amount, 0)
                + COALESCE(w.total_functional_expenses_fundraising_amount, 0))
                > w.total_functional_expenses_total_amount * 1.005
                THEN 'breakdowns_exceed_total'
            WHEN ABS(
                (COALESCE(w.total_functional_expenses_program_amount, 0)
                + COALESCE(w.total_functional_expenses_management_general_amount, 0)
                + COALESCE(w.total_functional_expenses_fundraising_amount, 0))
                / w.total_functional_expenses_total_amount - 1
            ) <= 0.005
                THEN 'ok'
            ELSE 'breakdowns_partial'
        END AS expense_composition_quality
    FROM with_prior w
),

max_year AS (
    SELECT MAX(tax_year) AS max_tax_year FROM base
)

SELECT
    -- Identity
    v.affiliate_key,
    v.ein,
    v.hfhi_partner_id,
    v.hfhi_account_name,
    v.affiliate_name,
    v.affiliate_state,
    v.is_hfhi_affiliate,
    v.form_type,
    v.tax_year,

    -- Expense metrics
    v.current_year_total_expenses_amount,
    v.total_functional_expenses_total_amount,
    v.total_functional_expenses_program_amount,
    v.total_functional_expenses_management_general_amount,
    v.total_functional_expenses_fundraising_amount,
    v.expense_composition_quality,

    -- Composition ratios — NULL when quality != 'ok'
    CASE WHEN v.expense_composition_quality = 'ok'
        THEN {{ safe_divide('v.total_functional_expenses_program_amount',
                           'v.total_functional_expenses_total_amount') }} * 100
    END AS program_expense_percentage,
    CASE WHEN v.expense_composition_quality = 'ok'
        THEN {{ safe_divide('v.total_functional_expenses_management_general_amount',
                           'v.total_functional_expenses_total_amount') }} * 100
    END AS management_general_expense_percentage,
    CASE WHEN v.expense_composition_quality = 'ok'
        THEN {{ safe_divide('v.total_functional_expenses_fundraising_amount',
                           'v.total_functional_expenses_total_amount') }} * 100
    END AS fundraising_expense_percentage,

    -- Year-over-year deltas
    v.prior_year_total_expenses_amount,
    (v.current_year_total_expenses_amount - v.prior_year_total_expenses_amount)
        AS yoy_expense_change_amount,
    {{ yoy_pct('v.current_year_total_expenses_amount',
               'v.prior_year_total_expenses_amount') }}
        AS yoy_expense_change_percentage,

    -- Rankings
    DENSE_RANK() OVER (
        PARTITION BY v.tax_year
        ORDER BY v.current_year_total_expenses_amount DESC NULLS LAST
    ) AS expense_rank_year,
    DENSE_RANK() OVER (
        PARTITION BY v.tax_year, v.affiliate_state
        ORDER BY v.current_year_total_expenses_amount DESC NULLS LAST
    ) AS expense_rank_year_state,

    -- Date helpers + audit
    CASE WHEN v.tax_year = MAX(v.tax_year) OVER (PARTITION BY v.ein)
         THEN TRUE ELSE FALSE END
        AS is_latest_year_indicator,
    CASE WHEN v.tax_year = m.max_tax_year THEN TRUE ELSE FALSE END
        AS is_global_latest_year_indicator,
    CASE WHEN v.tax_year >= m.max_tax_year - 4 THEN TRUE ELSE FALSE END
        AS in_5yr_window_indicator,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM validated v
CROSS JOIN max_year m