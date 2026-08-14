{{ config(severity='warn') }}
-- ============================================================================
-- Cross-rpt consistency test: Schedule R structural counts must match
-- between rpt_form_schedule_coverage and rpt_affiliate_scorecard.
--
-- Both rpt_* aggregate Schedule R counts INDEPENDENTLY from
-- fact_filing_schedule_r_related per Pattern B. They MUST agree.
--
-- Compares:
--   schedule_r_row_count
--   schedule_r_parts_count
-- ============================================================================

SELECT
    c.ein,
    c.tax_year,
    c.form_type,
    c.schedule_r_row_count        AS coverage_row_count,
    s.schedule_r_row_count        AS scorecard_row_count,
    c.schedule_r_parts_count      AS coverage_parts_count,
    s.schedule_r_parts_count      AS scorecard_parts_count
FROM {{ ref('rpt_form_schedule_coverage') }} c
JOIN {{ ref('rpt_affiliate_scorecard') }} s
  ON c.ein = s.ein
 AND c.tax_year = s.tax_year
 AND c.form_type = s.form_type
WHERE
       COALESCE(c.schedule_r_row_count,   -1) <> COALESCE(s.schedule_r_row_count,   -1)
    OR COALESCE(c.schedule_r_parts_count, -1) <> COALESCE(s.schedule_r_parts_count, -1)
