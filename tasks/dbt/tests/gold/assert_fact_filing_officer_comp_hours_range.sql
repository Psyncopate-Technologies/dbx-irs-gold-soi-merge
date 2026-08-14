-- Fails if average_hours_per_week_rt is outside 0-168 (hours in a week).
SELECT ein, tax_year, person_nm, average_hours_per_week_rt
FROM {{ ref('fact_filing_officer_compensation') }}
WHERE average_hours_per_week_rt IS NOT NULL
  AND (average_hours_per_week_rt < 0 OR average_hours_per_week_rt > 168)
