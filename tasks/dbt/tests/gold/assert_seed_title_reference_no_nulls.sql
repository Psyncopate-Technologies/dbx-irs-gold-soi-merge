-- Fails if any row in the seed has a NULL or empty raw_title or corrected_title.
SELECT *
FROM {{ ref('seed_title_reference') }}
WHERE raw_title       IS NULL OR TRIM(raw_title)       = ''
   OR corrected_title IS NULL OR TRIM(corrected_title) = ''
