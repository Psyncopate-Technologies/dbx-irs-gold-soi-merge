-- ============================================================================
-- rpt_officer_detail — Officer / key employee compensation detail
-- ----------------------------------------------------------------------------
-- Per-officer detail with compensation breakdown, top-N rank within filing.
-- ============================================================================

{{ 
    config(
        tags=['report', 'officer_detail'],
        schema='gold'
    )
}}

WITH officers AS (
    SELECT
        o.affiliate_key,
        o.ein,
        o.tax_year,
        o.form_type,
        o.officer_row_hash,
        o.officer_name,
        COALESCE(tr.corrected_title, o.title_txt) AS title_txt,
        o.average_hours_per_week_rt,
        o.average_hours_per_week_related_org_rt,
        -- Role indicators
        o.officer_ind,
        o.individual_trustee_or_director_ind,
        o.institutional_trustee_ind,
        o.key_employee_ind,
        o.highest_compensated_employee_ind,
        o.former_ofcr_director_trustee_ind,
        -- Compensation
        o.reportable_comp_from_org_amt,
        o.reportable_comp_from_rltd_org_amt,
        o.other_compensation_amt,
        o.total_compensation_amt,
        o.hfhi_account_name,
        o.is_hfhi_affiliate,
        o.hfhi_partner_id,
        o.affiliate_name,
        o.affiliate_state
    FROM {{ ref('fact_filing_officer_compensation') }} o
    LEFT JOIN {{ ref('seed_title_reference') }} tr
        ON UPPER(TRIM(o.title_txt)) = UPPER(TRIM(tr.raw_title))
),

filing_totals AS (
    SELECT
        ein, tax_year, form_type,
        SUM(total_compensation_amt) AS filing_total_officer_compensation_amount
    FROM officers
    GROUP BY ein, tax_year, form_type
),

with_ranks AS (
    SELECT
        o.*,
        DENSE_RANK() OVER (
            PARTITION BY o.ein, o.tax_year, o.form_type
            ORDER BY o.total_compensation_amt DESC NULLS LAST
        ) AS top_comp_rank_within_filing
    FROM officers o
),

max_year AS (
    SELECT MAX(tax_year) AS max_tax_year FROM officers
)

SELECT
    w.affiliate_key,
    w.ein,
    w.tax_year,
    w.form_type,

    -- Enrichment
    w.is_hfhi_affiliate,
    w.hfhi_partner_id,
    w.hfhi_account_name,
    w.affiliate_name,
    w.affiliate_state,

    -- Officer identity
    w.officer_row_hash,
    INITCAP(w.officer_name) AS officer_name,
    {{ title_case('w.title_txt') }} AS title_text,
    w.average_hours_per_week_rt AS average_hours_per_week_filing_org_rate,
    w.average_hours_per_week_related_org_rt AS average_hours_per_week_related_org_rate,

    -- Compensation
    w.reportable_comp_from_org_amt AS compensation_from_filing_org_amount,
    w.reportable_comp_from_rltd_org_amt AS compensation_from_related_orgs_amount,
    w.other_compensation_amt AS other_compensation_amount,
    w.total_compensation_amt AS total_compensation_amount,

    -- Role indicators (verbose BI-facing)
    w.officer_ind AS is_officer_indicator,
    w.individual_trustee_or_director_ind AS is_individual_trustee_or_director_indicator,
    w.institutional_trustee_ind AS is_institutional_trustee_indicator,
    w.key_employee_ind AS is_key_employee_indicator,
    w.highest_compensated_employee_ind AS is_highest_compensated_employee_indicator,
    w.former_ofcr_director_trustee_ind AS is_former_officer_director_trustee_indicator,
    -- TRUE when no IRS role box was checked on Part VII Section A
    NOT (
        coalesce(w.officer_ind,                          false)
        OR coalesce(w.individual_trustee_or_director_ind, false)
        OR coalesce(w.institutional_trustee_ind,          false)
        OR coalesce(w.key_employee_ind,                   false)
        OR coalesce(w.highest_compensated_employee_ind,   false)
        OR coalesce(w.former_ofcr_director_trustee_ind,   false)
    ) AS has_missing_role_classification_indicator,

    -- Derived metrics
    w.top_comp_rank_within_filing,
    {{ safe_divide('w.total_compensation_amt',
                   'ft.filing_total_officer_compensation_amount') }} * 100
        AS pct_of_filing_officer_compensation_percentage,

    -- Date helpers + audit
    CASE WHEN w.tax_year = MAX(w.tax_year) OVER (PARTITION BY w.ein)
         THEN TRUE ELSE FALSE END
        AS is_latest_year_indicator,
    CASE WHEN w.tax_year = m.max_tax_year THEN TRUE ELSE FALSE END
        AS is_global_latest_year_indicator,
    CASE WHEN w.tax_year >= m.max_tax_year - 4 THEN TRUE ELSE FALSE END
        AS in_5yr_window_indicator,
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM with_ranks w
LEFT JOIN filing_totals ft ON w.ein = ft.ein AND w.tax_year = ft.tax_year AND w.form_type = ft.form_type
CROSS JOIN max_year m