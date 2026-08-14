-- ============================================================================
-- rpt_affiliate_scorecard — (Affiliate Scorecard)
-- ----------------------------------------------------------------------------
-- Composite executive scorecard.
--
-- Reads ONLY from facts and dimensions — no rpt → rpt dependencies:
--   * fact_filing                       (financials + balance sheet + YoY + form indicators)
--   * fact_filing_schedule_a_support    (Schedule A public support test %)
--   * fact_filing_schedule_r_related    (Schedule R structural counts)
--   * fact_filing_officer_comp          (officer counts)
--   * dim_affiliate                    (conformed affiliate_key via JOIN through fact_filing)
--
-- Grain: ein × tax_year × form_type
--
-- Several CTEs here duplicate logic also computed in other rpt_* models.
-- They are intentionally parallel (NOT shared via intermediates) — each
-- rpt_* is self-contained. Logic MUST match across rpt_*. 
--
--   * Schedule A projection         → parallels rpt_form_schedule_coverage
--   * YoY financial computation     → parallels rpt_affiliate_yoy_financial
--   * Form/schedule indicators      → parallels rpt_form_schedule_coverage
--   * Schedule R counts             → parallels rpt_form_schedule_coverage
--
-- If you change ANY of these CTEs, update the parallel logic in the named
-- rpt_* and rerun the consistency tests.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Financials + balance sheet from fact_filing (parallels rpt_affiliate_yoy_financial)
-- ----------------------------------------------------------------------------

WITH financials AS (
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
        total_net_assets_fund_balance_eoy_amt AS net_assets_fund_balance_eoy_amount,
        total_employee_cnt AS total_employee_count
    FROM {{ref('fact_filing')}}
),

-- ----------------------------------------------------------------------------
-- YoY priors via LAG (parallels rpt_affiliate_yoy_financial)
-- ----------------------------------------------------------------------------
with_prior AS (
    SELECT
        f.*,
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
    FROM financials f
),

-- ----------------------------------------------------------------------------
-- Form-type + schedule presence indicators (parallels rpt_form_schedule_coverage)
-- ----------------------------------------------------------------------------
form_coverage AS (
    SELECT
        ein,
        tax_year,
        form_type,
        CASE WHEN form_type = '990' THEN TRUE ELSE FALSE END AS filed_form_990_indicator,
        CASE WHEN form_type = '990EZ' THEN TRUE ELSE FALSE END AS filed_form_990ez_indicator,
        COALESCE(schedule_a_present, FALSE) AS has_schedule_a_indicator,
        COALESCE(schedule_r_present, FALSE) AS has_schedule_r_indicator
    FROM {{ref('fact_filing')}}
),

-- ----------------------------------------------------------------------------
-- Schedule R structural counts (parallels rpt_form_schedule_coverage's sched_r_agg)
-- ----------------------------------------------------------------------------
sched_r_agg AS (
    SELECT
        ein,
        tax_year,
        form_type,
        COUNT(*) AS schedule_r_row_count,
        COUNT(DISTINCT schedule_r_part) AS schedule_r_parts_count
    FROM {{ref('fact_filing_schedule_r_related')}}
    GROUP BY ein, tax_year, form_type
),

-- ----------------------------------------------------------------------------
-- Schedule A projection (parallels rpt_form_schedule_coverage's sched_a_data)
-- Silver is one-row-per-filing — Part II / Part III pivoted into columns.
-- ----------------------------------------------------------------------------
sched_a AS (
    SELECT
        ein,
        tax_year,
        form_type,
        part2_public_support_pct AS schedule_a_part_2_public_support_percentage,
        part3_public_support_pct AS schedule_a_part_3_public_support_percentage
    FROM {{ref('fact_filing_schedule_a_support')}}
),

-- ----------------------------------------------------------------------------
-- Officer summary (parallels nothing — scorecard-only)
-- ----------------------------------------------------------------------------
officer_agg AS (
    SELECT
        ein,
        tax_year,
        form_type,
        COUNT(*) AS officer_count,
        COUNT(*) FILTER (WHERE total_compensation_amt > 0) AS compensated_officer_count
    FROM {{ref('fact_filing_officer_compensation')}}
    GROUP BY ein, tax_year, form_type
),

-- ----------------------------------------------------------------------------
-- Top-decile revenue ranking (scorecard-only)
-- ----------------------------------------------------------------------------
top_decile AS (
    SELECT
        ein,
        tax_year,
        form_type,
        NTILE(10) OVER (
            PARTITION BY tax_year
            ORDER BY cy_total_revenue_amt DESC NULLS LAST
        ) AS revenue_ntile
    FROM {{ref('fact_filing')}}
),

-- ----------------------------------------------------------------------------
-- Financial health indicators (scorecard-only)
-- ----------------------------------------------------------------------------
--
--   * Program Expense Ratio (mission efficiency)
--       = program service expenses / total expenses
--       Thresholds: Excellent ≥85% / Good 65-84% / Needs Improvement <65%
--
--   * Liabilities-to-Assets Ratio (balance sheet solvency)
--       = total liabilities / total assets
--       Thresholds: Low <30% / Moderate 30-60% / High 60-99% / Critical ≥100%
--
-- Both ratios computed once in fact_filing (form-aware CASE for 990 vs
-- 990-EZ). Here we pull the raw ratios and compute the 3-year rolling
-- average using a window over (PARTITION BY ein ORDER BY tax_year ROWS
-- BETWEEN 2 PRECEDING AND CURRENT ROW). AVG natively ignores NULLs/missing
-- rows, so partial-history affiliates get an average over whatever years
-- exist  
-- ----------------------------------------------------------------------------
health_indicators AS (
    SELECT
        ein,
        tax_year,
        form_type,
        program_expense_ratio,
        liabilities_to_assets_ratio,
        AVG(program_expense_ratio) OVER (
            PARTITION BY ein
            ORDER BY tax_year
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS program_expense_ratio_3yr_avg,
        AVG(liabilities_to_assets_ratio) OVER (
            PARTITION BY ein
            ORDER BY tax_year
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS liabilities_to_assets_ratio_3yr_avg
    FROM {{ ref('fact_filing') }}
),

max_year AS (
    SELECT MAX(tax_year) AS max_tax_year FROM financials
)

-- ============================================================================
-- Final SELECT
-- ============================================================================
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
    -- Prior-year (for trend display alongside YoY %)
    w.prior_year_total_revenue_amount,
    w.prior_year_total_expenses_amount,
    w.prior_year_net_amount,
    w.prior_year_total_assets_eoy_amount,
    w.prior_year_net_assets_eoy_amount,
    -- YoY change percentages (computed locally — parallels rpt_affiliate_yoy_financial)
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

    -- Form + schedule coverage (computed locally — parallels rpt_form_schedule_coverage)
    fc.filed_form_990_indicator,
    fc.filed_form_990ez_indicator,
    fc.has_schedule_a_indicator,
    fc.has_schedule_r_indicator,
    COALESCE(sr.schedule_r_row_count, 0) AS schedule_r_row_count,
    COALESCE(sr.schedule_r_parts_count, 0) AS schedule_r_parts_count,

    -- Schedule A public-support metrics (computed locally — parallels rpt_form_schedule_coverage)
    sa.schedule_a_part_2_public_support_percentage,
    sa.schedule_a_part_3_public_support_percentage,

    -- Officer summary
    COALESCE(oa.officer_count, 0) AS officer_count,
    COALESCE(oa.compensated_officer_count, 0) AS compensated_officer_count,
    COALESCE( w.total_employee_count,0) AS total_employee_count,

    -- Stratification + health
    CASE WHEN td.revenue_ntile = 1 THEN TRUE ELSE FALSE END
        AS is_top_decile_revenue_indicator,
    
    -- Financial health indicators 
    hi.program_expense_ratio,
    {{ program_expense_classifier('hi.program_expense_ratio') }}
        AS program_expense_classification,
    hi.program_expense_ratio_3yr_avg,
    {{ program_expense_classifier('hi.program_expense_ratio_3yr_avg') }}
        AS program_expense_classification_3yr_avg,

    hi.liabilities_to_assets_ratio,
    {{ liabilities_to_assets_classifier('hi.liabilities_to_assets_ratio') }}
        AS liabilities_to_assets_classification,
    hi.liabilities_to_assets_ratio_3yr_avg,
    {{ liabilities_to_assets_classifier('hi.liabilities_to_assets_ratio_3yr_avg') }}
        AS liabilities_to_assets_classification_3yr_avg,

    -- Date helpers + audit
    -- Two parallel latest-year indicators   
    --   is_latest_year_indicator → PER-AFFILIATE: TRUE for each
    --     affiliate's most recent filed year. Use for per-affiliate KPIs,
    --     scorecards, drill-downs, leaderboards, "current state" cards.
    --     Every affiliate has exactly ONE TRUE row, regardless of whether
    --     they filed in the most recent calendar year.
    --
    --   is_global_latest_year_indicator → GLOBAL: TRUE only for rows
    --     where tax_year equals the dataset-wide max. Use for fiscal-year-
    --     anchored aggregations ("FY2024 total revenue across all
    --     affiliates"). Affiliates that haven't filed the latest FY have
    --     ZERO TRUE rows.
    -- ------------------------------------------------------------------------
    CASE WHEN w.tax_year = MAX(w.tax_year) OVER (PARTITION BY w.ein)
         THEN TRUE ELSE FALSE END
        AS is_latest_year_indicator,
    CASE WHEN w.tax_year = m.max_tax_year THEN TRUE ELSE FALSE END
        AS is_global_latest_year_indicator,

    CASE WHEN w.tax_year >= m.max_tax_year - 4 THEN TRUE ELSE FALSE END
        AS in_5yr_window_indicator,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM with_prior w
LEFT JOIN form_coverage fc 
ON w.ein = fc.ein 
AND w.tax_year = fc.tax_year 
AND w.form_type = fc.form_type
LEFT JOIN sched_r_agg sr 
ON w.ein = sr.ein 
AND w.tax_year = sr.tax_year 
AND w.form_type = sr.form_type
LEFT JOIN sched_a sa 
ON w.ein = sa.ein 
AND w.tax_year = sa.tax_year 
AND w.form_type = sa.form_type
LEFT JOIN officer_agg oa 
ON w.ein = oa.ein 
AND w.tax_year = oa.tax_year 
AND w.form_type = oa.form_type
LEFT JOIN top_decile td 
ON w.ein = td.ein 
AND w.tax_year = td.tax_year 
AND w.form_type = td.form_type
LEFT JOIN health_indicators hi 
ON w.ein = hi.ein 
AND w.tax_year = hi.tax_year 
AND w.form_type = hi.form_type
CROSS JOIN max_year m;
