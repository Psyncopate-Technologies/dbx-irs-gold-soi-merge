-- ============================================================================
-- rpt_affiliate_yoy_financial —  (Affiliate YoY Financial)
-- ----------------------------------------------------------------------------
-- Comprehensive YoY view: current + prior year for revenue, expenses, net,
-- total assets, total liabilities, net assets + derived ratios. 
--
-- Source: fact_filing
-- Grain: ein × tax_year × form_type
-- Note: Balance sheet (total_assets, total_liabilities, net_assets) is
-- 990-only — Part X not produced on 990-EZ; those columns NULL for EZ rows.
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
        cy_revenues_less_expenses_amt AS current_year_revenues_less_expenses_amount,
        part10_total_assets_eoy_amt AS total_assets_eoy_amount,
        part10_total_liabilities_eoy_amt AS total_liabilities_eoy_amount,
        total_net_assets_fund_balance_eoy_amt AS net_assets_fund_balance_eoy_amount
    FROM {{ ref('fact_filing') }}
),

with_prior AS (
    SELECT
        b.*,
        LAG(current_year_total_revenue_amount)
            OVER (PARTITION BY ein ORDER BY tax_year)
            AS prior_year_total_revenue_amount,
        LAG(current_year_total_expenses_amount)
            OVER (PARTITION BY ein ORDER BY tax_year)
            AS prior_year_total_expenses_amount,
        LAG(current_year_revenues_less_expenses_amount)
            OVER (PARTITION BY ein ORDER BY tax_year)
            AS prior_year_net_amount,
        LAG(total_assets_eoy_amount)
            OVER (PARTITION BY ein ORDER BY tax_year)
            AS prior_year_total_assets_eoy_amount,
        LAG(net_assets_fund_balance_eoy_amount)
            OVER (PARTITION BY ein ORDER BY tax_year)
            AS prior_year_net_assets_eoy_amount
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
    -- Current-year financials + balance sheet
    w.current_year_total_revenue_amount,
    w.current_year_total_expenses_amount,
    w.current_year_revenues_less_expenses_amount,
    w.total_assets_eoy_amount,
    w.total_liabilities_eoy_amount,
    w.net_assets_fund_balance_eoy_amount,
    -- Prior-year financials + balance sheet
    w.prior_year_total_revenue_amount,
    w.prior_year_total_expenses_amount,
    w.prior_year_net_amount,
    w.prior_year_total_assets_eoy_amount,
    w.prior_year_net_assets_eoy_amount,
    -- YoY change percentages
    {{ yoy_pct('w.current_year_total_revenue_amount',
               'w.prior_year_total_revenue_amount') }}
        AS revenue_yoy_change_percentage,
    {{ yoy_pct('w.current_year_total_expenses_amount',
               'w.prior_year_total_expenses_amount') }}
        AS expense_yoy_change_percentage,
    {{ yoy_pct('w.current_year_revenues_less_expenses_amount',
               'w.prior_year_net_amount') }}
        AS net_yoy_change_percentage,
    {{ yoy_pct('w.total_assets_eoy_amount',
               'w.prior_year_total_assets_eoy_amount') }}
        AS total_assets_yoy_change_percentage,
    {{ yoy_pct('w.net_assets_fund_balance_eoy_amount',
               'w.prior_year_net_assets_eoy_amount') }}
        AS net_assets_yoy_change_percentage,
    -- Derived ratios
    {{ safe_divide('w.current_year_revenues_less_expenses_amount',
                   'w.current_year_total_revenue_amount') }} * 100
        AS operating_margin_percentage,
    {{ safe_divide('w.current_year_total_expenses_amount',
                   'w.current_year_total_revenue_amount') }} * 100
        AS expense_ratio_percentage,
    -- Date helpers + audit
    -- is_latest_year_indicator: PER-AFFILIATE (May 2026 sweep across all rpts)
    CASE WHEN w.tax_year = MAX(w.tax_year) OVER (PARTITION BY w.ein)
         THEN TRUE ELSE FALSE END
        AS is_latest_year_indicator,
    -- is_global_latest_year_indicator: GLOBAL (dataset-wide MAX(tax_year))
    CASE WHEN w.tax_year = m.max_tax_year THEN TRUE ELSE FALSE END
        AS is_global_latest_year_indicator,
    CASE WHEN w.tax_year >= m.max_tax_year - 4 THEN TRUE ELSE FALSE END
        AS in_5yr_window_indicator,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM with_prior w
CROSS JOIN max_year m