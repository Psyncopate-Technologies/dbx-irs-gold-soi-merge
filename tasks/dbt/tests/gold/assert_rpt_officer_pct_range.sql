-- Fails if pct_of_filing_officer_compensation_percentage is outside 0-100.
SELECT ein, tax_year, officer_row_hash, pct_of_filing_officer_compensation_percentage
FROM {{ ref('rpt_officer_detail') }}
WHERE pct_of_filing_officer_compensation_percentage IS NOT NULL
  AND (pct_of_filing_officer_compensation_percentage < 0
       OR pct_of_filing_officer_compensation_percentage > 100)
