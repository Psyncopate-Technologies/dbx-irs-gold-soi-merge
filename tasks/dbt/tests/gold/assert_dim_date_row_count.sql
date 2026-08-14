-- Fails if dim_date doesn't have exactly 101 rows (2000-2100 inclusive).
SELECT COUNT(*) AS row_count
FROM {{ ref('dim_date') }}
HAVING COUNT(*) <> 101
