-- Fails if 990-EZ rows have populated government_grants_amount.
-- Part VIII is not produced on 990-EZ.
SELECT ein, tax_year, form_type, government_grants_amount
FROM {{ ref('rpt_government_grants_dashboard') }}
WHERE form_type = '990EZ' AND government_grants_amount IS NOT NULL
