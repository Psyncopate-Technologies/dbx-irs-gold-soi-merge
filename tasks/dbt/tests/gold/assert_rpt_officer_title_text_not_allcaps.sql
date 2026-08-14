-- Fails if any multi-word title_text is entirely uppercase.
-- Single-word abbreviations (CEO, VP, CFO, etc.) are excluded — they are
-- legitimately all-caps after title_case formatting.
-- Multi-word titles consisting ONLY of known abbreviations (e.g., "VP CFO",
-- "SVP COO") are also excluded — title_case restores each abbreviation to
-- ALL CAPS, so an abbreviation-only title is legitimately all-caps.
-- A hit here means title_case() was not applied or broke silently.
SELECT ein, tax_year, officer_row_hash, title_text
FROM {{ ref('rpt_officer_detail') }}
WHERE title_text IS NOT NULL
  AND title_text LIKE '% %'
  AND title_text = UPPER(title_text)
  -- After stripping all known abbreviations, any remaining uppercase letters
  -- indicate a word that should have been lowercased by title_case.
  AND REGEXP_REPLACE(
        REGEXP_REPLACE(
            title_text,
            '\\b(VP|SVP|EVP|CEO|CFO|COO|CAO|CIO|CSO|CDO|HCS|TCIS|LAC|IT)\\b',
            ''
        ),
        '[^A-Z]', ''
      ) <> ''
