-- Fails if any (ein, tax_year, form_type) combination appears more than once
-- in the spine fact. Enforces the grain contract.
SELECT ein, tax_year, form_type, COUNT(*) AS cnt
FROM {{ ref('fact_filing') }}
GROUP BY ein, tax_year, form_type
HAVING COUNT(*) > 1
