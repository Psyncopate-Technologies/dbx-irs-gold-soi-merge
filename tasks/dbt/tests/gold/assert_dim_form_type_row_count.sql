-- Fails if dim_form_type does not have exactly 2 rows.
SELECT COUNT(*) AS row_count
FROM {{ ref('dim_form_type') }}
HAVING COUNT(*) <> 2
