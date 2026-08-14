-- Fails if Schedule A public support percentages are outside 0-100.
SELECT ein, tax_year, part2_public_support_pct, part3_public_support_pct
FROM {{ ref('fact_filing_schedule_a_support') }}
WHERE (part2_public_support_pct IS NOT NULL AND (part2_public_support_pct < 0 OR part2_public_support_pct > 100))
   OR (part3_public_support_pct IS NOT NULL AND (part3_public_support_pct < 0 OR part3_public_support_pct > 100))
