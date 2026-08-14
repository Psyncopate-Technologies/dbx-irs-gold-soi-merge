-- Fails if any corrected_title is not fully uppercase.
-- The seed stores raw corrections in UPPERCASE; title_case() handles display formatting.
-- A mixed-case corrected_title would pass through title_case() incorrectly.
SELECT raw_title, corrected_title
FROM {{ ref('seed_title_reference') }}
WHERE corrected_title != UPPER(corrected_title)
