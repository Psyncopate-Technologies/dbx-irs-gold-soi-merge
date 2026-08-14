-- Fails if Schedule R fact contains any non-990 rows.
SELECT DISTINCT form_type FROM {{ ref('fact_filing_schedule_r_related') }} WHERE form_type <> '990'
