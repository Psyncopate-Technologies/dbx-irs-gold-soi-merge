{{ config(severity='warn') }}
-- Fails if 990-EZ rows have TRUE for any of the 8 schedules that don't exist on 990-EZ:
-- Schedule D, F, H, I, J, K, M, R (per IRS 990-EZ instructions).
SELECT ein, tax_year, form_type
FROM {{ ref('fact_filing') }}
WHERE form_type = '990EZ'
  AND (schedule_d_present = TRUE
    OR schedule_f_present = TRUE
    OR schedule_h_present = TRUE
    OR schedule_i_present = TRUE
    OR schedule_j_present = TRUE
    OR schedule_k_present = TRUE
    OR schedule_m_present = TRUE
    OR schedule_r_present = TRUE)
