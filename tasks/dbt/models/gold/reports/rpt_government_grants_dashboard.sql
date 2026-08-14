-- ============================================================================
-- rpt_government_grants_dashboard 
-- ----------------------------------------------------------------------------
-- Government grants per (affiliate × year). Includes BOTH 990 and 990-EZ
-- rows — 990-EZ rows carry NULL for government_grants_amount (Part VIII
-- not produced on 990-EZ). Composition ratios + YoY + national/state rank.
--
-- Source: fact_filing
-- Grain: ein × tax_year × form_type
-- ============================================================================
{{ 
    config(
        tags=['report', 'government_grants_dashboard'],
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
        government_grants_amt AS government_grants_amount,
        total_contributions_amt AS total_contributions_amount,
        cy_total_revenue_amt AS current_year_total_revenue_amount
    FROM {{ ref('fact_filing') }}
),

with_prior AS (
    SELECT
        b.*,
        LAG(government_grants_amount)
            OVER (PARTITION BY ein ORDER BY tax_year)
            AS prior_year_government_grants_amount
    FROM base b
),

validated AS (
    SELECT
        *,
        CASE
            WHEN current_year_total_revenue_amount IS NULL
              OR current_year_total_revenue_amount <= 0
                THEN 'negative_or_zero_revenue'
            WHEN government_grants_amount > current_year_total_revenue_amount
                THEN 'grants_exceed_revenue'
            ELSE 'ok'
        END AS grants_pct_revenue_quality
    FROM with_prior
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

    -- Government grants metrics
    w.government_grants_amount,
    w.total_contributions_amount,
    w.current_year_total_revenue_amount,

    -- Composition ratios
    {{ safe_divide('w.government_grants_amount',
                   'w.total_contributions_amount') }} * 100
        AS government_grants_percentage_of_contributions,
    CASE WHEN w.grants_pct_revenue_quality = 'ok'
         THEN {{ safe_divide('w.government_grants_amount',
                             'w.current_year_total_revenue_amount') }} * 100
    END AS government_grants_percentage_of_revenue,
    w.grants_pct_revenue_quality,

    -- Year-over-year deltas
    w.prior_year_government_grants_amount,
    (w.government_grants_amount - w.prior_year_government_grants_amount)
        AS yoy_government_grants_change_amount,
    {{ yoy_pct('w.government_grants_amount',
               'w.prior_year_government_grants_amount') }}
        AS yoy_government_grants_change_percentage,

    -- Rankings
    RANK() OVER (
        PARTITION BY w.tax_year
        ORDER BY w.government_grants_amount DESC NULLS LAST
    ) AS government_grants_rank_year,
    RANK() OVER (
        PARTITION BY w.tax_year, w.affiliate_state
        ORDER BY w.government_grants_amount DESC NULLS LAST
    ) AS government_grants_rank_year_state,

    -- Date helpers + audit
    CASE WHEN w.tax_year = MAX(w.tax_year) OVER (PARTITION BY w.ein)
         THEN TRUE ELSE FALSE END
        AS is_latest_year_indicator,
    CASE WHEN w.tax_year = m.max_tax_year THEN TRUE ELSE FALSE END
        AS is_global_latest_year_indicator,
    CASE WHEN w.tax_year >= m.max_tax_year - 4 THEN TRUE ELSE FALSE END
        AS in_5yr_window_indicator,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM validated w
CROSS JOIN max_year m;



