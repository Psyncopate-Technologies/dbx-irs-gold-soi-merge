-- Fails if Part X balance sheet identity is violated:
--   total_assets = total_liabilities + total_net_assets
-- (with $1 tolerance for rounding). 990 only.
SELECT ein, tax_year, form_type,
       part10_total_assets_eoy_amt,
       part10_total_liabilities_eoy_amt,
       total_net_assets_fund_balance_eoy_amt
FROM {{ ref('fact_filing') }}
WHERE form_type = '990'
  AND part10_total_assets_eoy_amt IS NOT NULL
  AND part10_total_liabilities_eoy_amt IS NOT NULL
  AND total_net_assets_fund_balance_eoy_amt IS NOT NULL
  AND ABS(part10_total_assets_eoy_amt
          - (part10_total_liabilities_eoy_amt + total_net_assets_fund_balance_eoy_amt)) > 1.00
