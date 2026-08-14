-- Fails if percentage_ownership is outside 0-100 (Parts III/IV only).
SELECT ein, schedule_r_part, percentage_ownership
FROM {{ ref('fact_filing_schedule_r_related') }}
WHERE percentage_ownership IS NOT NULL
  AND (percentage_ownership < 0 OR percentage_ownership > 100)
