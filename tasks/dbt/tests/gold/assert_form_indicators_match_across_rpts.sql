{{ config(severity='warn') }}
-- ============================================================================
-- Cross-rpt consistency test: form and Schedule-presence indicators must
-- match between rpt_form_schedule_coverage and rpt_affiliate_scorecard.
--
-- Both rpt_* compute these indicators INDEPENDENTLY from fact_filing p. They MUST agree.
--
-- Compares:
--   filed_form_990_indicator
--   filed_form_990ez_indicator
--   has_schedule_a_indicator(vs schedule_a_present in coverage)
--   has_schedule_r_indicator(vs schedule_r_present in coverage)
--
-- Coverage exposes the indicators with shorter names (schedule_a_present etc.);
-- scorecard uses the verbose "has_schedule_X_indicator" naming. The
-- underlying booleans must agree.
-- ============================================================================

SELECT
    c.ein,
    c.tax_year,
    c.form_type,
    c.filed_form_990_indicator AS coverage_filed_990,
    s.filed_form_990_indicator AS scorecard_filed_990,
    c.filed_form_990ez_indicator AS coverage_filed_990ez,
    s.filed_form_990ez_indicator AS scorecard_filed_990ez,
    c.schedule_a_present AS coverage_has_sched_a,
    s.has_schedule_a_indicator AS scorecard_has_sched_a,
    c.schedule_r_present AS coverage_has_sched_r,
    s.has_schedule_r_indicator AS scorecard_has_sched_r
FROM {{ ref('rpt_form_schedule_coverage') }} c
JOIN {{ ref('rpt_affiliate_scorecard') }} s
  ON c.ein = s.ein
 AND c.tax_year = s.tax_year
 AND c.form_type = s.form_type
WHERE
       COALESCE(c.filed_form_990_indicator, FALSE) <> COALESCE(s.filed_form_990_indicator,   FALSE)
    OR COALESCE(c.filed_form_990ez_indicator, FALSE) <> COALESCE(s.filed_form_990ez_indicator, FALSE)
    OR COALESCE(c.schedule_a_present, FALSE) <> COALESCE(s.has_schedule_a_indicator,   FALSE)
    OR COALESCE(c.schedule_r_present, FALSE) <> COALESCE(s.has_schedule_r_indicator,   FALSE)
