{{ config(severity='warn') }}
-- Fails if 990-EZ rows have populated Part VIII columns (Part VIII is 990-only).
SELECT ein, tax_year, form_type
FROM {{ ref('fact_filing') }}
WHERE form_type = '990EZ'
  AND (government_grants_amt IS NOT NULL
    OR total_contributions_amt IS NOT NULL
    OR total_program_service_revenue_amt IS NOT NULL)
