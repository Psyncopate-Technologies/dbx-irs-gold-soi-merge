-- Fails if officer_count in scorecard doesn't match count from fact_filing_officer_comp.
WITH oc AS (
    SELECT ein, tax_year, form_type, COUNT(*) AS expected_count
    FROM {{ ref('fact_filing_officer_compensation') }}
    GROUP BY ein, tax_year, form_type
)
SELECT s.ein, s.tax_year, s.form_type, s.officer_count, oc.expected_count
FROM {{ ref('rpt_affiliate_scorecard') }} s
JOIN oc ON s.ein = oc.ein AND s.tax_year = oc.tax_year AND s.form_type = oc.form_type
WHERE s.officer_count <> oc.expected_count
