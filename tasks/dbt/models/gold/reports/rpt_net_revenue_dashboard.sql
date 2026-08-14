-- ============================================================================
-- rpt_net_revenue_dashboard — Net Revenue)
-- ----------------------------------------------------------------------------
-- Revenue minus expenses per (affiliate × year). Carries net_margin and
-- the financial_health_flag (shared  with rpt_affiliate_scorecard).
--
-- Source: fact_filing
-- Grain: ein × tax_year × form_type
--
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
        cy_total_revenue_amt AS current_year_total_revenue_amount,
        cy_total_expenses_amt AS current_year_total_expenses_amount,
        cy_revenues_less_expenses_amt AS current_year_revenues_less_expenses_amount
    FROM {{ ref('fact_filing') }}
),

with_prior AS (
    SELECT
        b.*,
        LAG(current_year_revenues_less_expenses_amount)
            OVER (PARTITION BY ein ORDER BY tax_year)
            AS prior_year_net_amount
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
    -- Current-year financials
    w.current_year_total_revenue_amount,
    w.current_year_total_expenses_amount,
    w.current_year_revenues_less_expenses_amount,

    -- Margin ratio
    {{ safe_divide('w.current_year_revenues_less_expenses_amount',
                   'w.current_year_total_revenue_amount') }} * 100
        AS net_margin_percentage,
    -- Year-over-year deltas
    w.prior_year_net_amount,
    (w.current_year_revenues_less_expenses_amount - w.prior_year_net_amount)
        AS yoy_net_change_amount,
    {{ yoy_pct('w.current_year_revenues_less_expenses_amount',
               'w.prior_year_net_amount') }}
        AS yoy_net_change_percentage,
    'Unknown' AS financial_health_flag,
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