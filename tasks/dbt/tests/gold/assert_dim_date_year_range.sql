-- Fails if any tax_year is outside 2000-2100 range.
SELECT tax_year FROM {{ ref('dim_date') }} WHERE tax_year NOT BETWEEN 2000 AND 2100
