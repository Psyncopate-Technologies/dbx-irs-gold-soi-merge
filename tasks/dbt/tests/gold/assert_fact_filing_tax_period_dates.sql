-- Fails if tax_period_begin > tax_period_end (impossible date range).
SELECT ein, tax_year, tax_period_begin, tax_period_end
FROM {{ ref('fact_filing') }}
WHERE tax_period_begin IS NOT NULL
  AND tax_period_end IS NOT NULL
  AND tax_period_begin > tax_period_end
