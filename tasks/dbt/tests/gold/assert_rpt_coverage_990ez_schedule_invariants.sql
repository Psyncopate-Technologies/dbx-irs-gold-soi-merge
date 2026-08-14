{{ config(severity='warn') }}
-- Fails if 990-EZ filers have TRUE for the 8 schedules that don't exist on 990-EZ.
SELECT ein, tax_year, form_type
FROM {{ ref('rpt_form_schedule_coverage') }}
WHERE form_type = '990EZ'
  AND (schedule_d_present = TRUE OR schedule_f_present = TRUE OR schedule_h_present = TRUE
    OR schedule_i_present = TRUE OR schedule_j_present = TRUE OR schedule_k_present = TRUE
    OR schedule_m_present = TRUE OR schedule_r_present = TRUE)
