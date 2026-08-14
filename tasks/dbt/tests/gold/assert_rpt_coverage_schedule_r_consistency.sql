-- Fails if sched_r_present = TRUE but schedule_r_row_count = 0 (inconsistent).
{{ config(severity='warn') }}

SELECT ein, tax_year, schedule_r_present, schedule_r_row_count, schedule_r_parts_count
FROM {{ ref('rpt_form_schedule_coverage') }}
WHERE schedule_r_present = TRUE AND schedule_r_row_count = 0
