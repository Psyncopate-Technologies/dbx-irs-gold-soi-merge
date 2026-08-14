{{ config(severity='warn') }}
-- Fails if filed_form_990_indicator and filed_form_990ez_indicator are both
-- the same value (XOR violation — should be exclusive).
SELECT ein, tax_year, filed_form_990_indicator, filed_form_990ez_indicator
FROM {{ ref('rpt_form_schedule_coverage') }}
WHERE filed_form_990_indicator = filed_form_990ez_indicator
