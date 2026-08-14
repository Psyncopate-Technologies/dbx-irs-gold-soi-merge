-- Fails if title_text is NULL for any officer row that has a source title_txt.
-- A NULL here means the COALESCE + title_case pipeline broke silently.
-- Officers whose source title_txt was already NULL are excluded — NULL output
-- is expected and correct in that case.
SELECT r.ein, r.tax_year, r.officer_row_hash
FROM {{ ref('rpt_officer_detail') }} r
JOIN {{ ref('fact_filing_officer_compensation') }} src
    ON r.officer_row_hash = src.officer_row_hash
WHERE r.title_text IS NULL
  AND src.title_txt IS NOT NULL
