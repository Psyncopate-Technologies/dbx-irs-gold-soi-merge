{{ config(severity='warn') }}
-- Fails if 990-EZ rows have populated Part X columns (Part X is 990-only).
SELECT ein, tax_year, form_type
FROM {{ ref('fact_filing') }}
WHERE form_type = '990EZ'
  AND (part10_total_assets_eoy_amt IS NOT NULL
    OR part10_total_liabilities_eoy_amt IS NOT NULL
    OR total_net_assets_fund_balance_eoy_amt IS NOT NULL)
