-- Fails if related_entity_ein is set but not 9 digits.
SELECT ein, schedule_r_part, related_entity_ein
FROM {{ ref('fact_filing_schedule_r_related') }}
WHERE related_entity_ein IS NOT NULL
  AND related_entity_ein NOT RLIKE '^[0-9]{9}$'
