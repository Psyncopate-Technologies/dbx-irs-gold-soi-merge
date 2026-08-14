{{ config(severity='warn') }}
-- ============================================================================
-- Cross-rpt consistency test: Schedule A public support % must match
-- between rpt_form_schedule_coverage and rpt_affiliate_scorecard.
--
-- Both rpt_* aggregate Schedule A INDEPENDENTLY from
-- fact_filing_schedule_a_support per Pattern B. They MUST produce identical
-- values for the same (ein × tax_year × form_type). If this test fails,
-- one of the rpt_* CTEs was updated without updating the parallel CTE.
--
-- Returns offending rows where coverage and scorecard disagree.
-- ============================================================================

SELECT
    c.ein,
    c.tax_year,
    c.form_type,
    c.schedule_a_part_2_public_support_percentage AS coverage_part_2_pct,
    s.schedule_a_part_2_public_support_percentage AS scorecard_part_2_pct,
    c.schedule_a_part_3_public_support_percentage AS coverage_part_3_pct,
    s.schedule_a_part_3_public_support_percentage AS scorecard_part_3_pct
FROM {{ ref('rpt_form_schedule_coverage') }} c
JOIN {{ ref('rpt_affiliate_scorecard') }} s
  ON c.ein = s.ein
 AND c.tax_year = s.tax_year
 AND c.form_type = s.form_type
WHERE
    -- Compare with NULL-safe equality. Sentinel -1 in COALESCE matches
    -- any NULL-vs-non-NULL or NULL-vs-NULL pair correctly.
    COALESCE(c.schedule_a_part_2_public_support_percentage, -1)
       <> COALESCE(s.schedule_a_part_2_public_support_percentage, -1)
 OR COALESCE(c.schedule_a_part_3_public_support_percentage, -1)
       <> COALESCE(s.schedule_a_part_3_public_support_percentage, -1)
