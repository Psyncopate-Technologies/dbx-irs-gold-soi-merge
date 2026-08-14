-- Fails if tax_year is outside 2000 to (current year + 1).
SELECT DISTINCT tax_year
FROM {{ ref('fact_filing') }}
WHERE tax_year NOT BETWEEN 2000 AND YEAR(CURRENT_DATE()) + 1
