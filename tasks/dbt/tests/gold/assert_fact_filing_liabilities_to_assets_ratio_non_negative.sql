{{ config(severity='warn') }}
-- Fails if liabilities_to_assets_ratio is negative for any filing.
-- Ratio can exceed 1 (over-leveraged org) but must be >= 0.
-- NULL is valid when total assets = 0 or source field is missing (typically 990-EZ rows missing Part II).
SELECT ein, tax_year, form_type, liabilities_to_assets_ratio
FROM {{ ref('fact_filing') }}
WHERE liabilities_to_assets_ratio IS NOT NULL
  AND liabilities_to_assets_ratio < 0
