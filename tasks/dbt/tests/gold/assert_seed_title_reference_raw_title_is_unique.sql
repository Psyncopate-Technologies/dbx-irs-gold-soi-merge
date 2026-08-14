-- Fails if any raw_title appears more than once in the seed.
-- Duplicate keys would cause a fan-out on the LEFT JOIN in rpt_officer_detail.
SELECT raw_title, COUNT(*) AS cnt
FROM {{ ref('seed_title_reference') }}
GROUP BY raw_title
HAVING cnt > 1
