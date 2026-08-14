-- ============================================================================
-- Gold: dim_affiliate
-- ============================================================================
-- One row per EIN appearing in the filings plus one row per HFHI-known
-- affiliate. Carries the HFHI partner identity (hfhi_partner_id,
-- hfhi_account_name) plus the filer-reported name/state from the most recent
-- filing. Non-affiliate filers are kept so the Dashboards team can compare
-- HFHI affiliates against peers on the same facts.
--
-- SCD — we track the master_affiliates seed's valid_from / valid_to but
-- flatten to the current-latest state in this dimension (the seed itself is
-- the history of record for SCD2-like queries). This keeps dim_affiliate as
-- a simple Type-1 lookup for Power BI joins.
-- ============================================================================

{{ 
    config(
        tags=['gold', 'dim', 'affiliate'],
        schema='gold',
    )
}}

WITH filings AS (
    SELECT
        ein,
        organization_name,
        filer_state,
        tax_year,
        _bronze_ingested_at,
        ROW_NUMBER() OVER (PARTITION BY ein ORDER BY tax_year DESC, _bronze_ingested_at DESC) AS rn
    FROM {{ ref('enr_affiliate_filing') }}
),

latest_filing AS (
    SELECT ein, organization_name AS filer_organization_name, filer_state, tax_year AS latest_tax_year
    FROM filings
    WHERE rn = 1
),

seed AS (
    SELECT
        affiliate_ein AS ein,
        hfhi_partner_id,
        affiliate_name as hfhi_account_name,
        affiliate_state,
        is_active,
        valid_from,
        valid_to
    FROM {{ ref('stg_master_affiliates') }}
    WHERE is_active = TRUE
      AND (valid_to IS NULL OR valid_to >= CURRENT_DATE())
)

SELECT
    -- -- Surrogate key (stable hash over EIN) ------------------
    abs(xxhash64(COALESCE(f.ein, s.ein))) AS affiliate_key,  
    COALESCE(f.ein, s.ein) AS ein,
    -- -- HFHI identity (NULL for non-affiliates) ---------------
    s.hfhi_partner_id,   
    s.hfhi_account_name,  
    COALESCE(s.hfhi_account_name, f.filer_organization_name) AS affiliate_name,   
    COALESCE(s.affiliate_state, f.filer_state) AS affiliate_state,   
    CASE WHEN s.ein IS NOT NULL THEN TRUE ELSE FALSE END AS is_hfhi_affiliate,  

    -- -- Filer details from most-recent filing ---------------
    f.filer_organization_name,   
    f.filer_state AS latest_filer_state,  
    f.latest_tax_year,    

    -- -- SCD metadata from seed ----------------------------
    s.valid_from,
    s.valid_to,

    -- -- Audit ----------------------------------------------
    CURRENT_TIMESTAMP() AS _gold_processed_at

FROM latest_filing f
FULL OUTER JOIN seed s
    ON f.ein = s.ein
