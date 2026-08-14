-- Fails if Schedule A fact contains any non-990 rows (Schedule A is 990-only).
SELECT DISTINCT form_type FROM {{ ref('fact_filing_schedule_a_support') }} WHERE form_type <> '990'
