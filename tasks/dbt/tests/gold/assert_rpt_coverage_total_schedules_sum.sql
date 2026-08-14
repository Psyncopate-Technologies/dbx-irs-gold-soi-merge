{{ config(severity='warn') }}
-- Fails if total_schedules_attached_count != sum of 16 schedule_X_present flags.
SELECT ein, tax_year, total_schedules_attached_count,
       (CAST(schedule_a_present AS INT) + CAST(schedule_b_present AS INT) +
        CAST(schedule_c_present AS INT) + CAST(schedule_d_present AS INT) +
        CAST(schedule_e_present AS INT) + CAST(schedule_f_present AS INT) +
        CAST(schedule_g_present AS INT) + CAST(schedule_h_present AS INT) +
        CAST(schedule_i_present AS INT) + CAST(schedule_j_present AS INT) +
        CAST(schedule_k_present AS INT) + CAST(schedule_l_present AS INT) +
        CAST(schedule_m_present AS INT) + CAST(schedule_n_present AS INT) +
        CAST(schedule_o_present AS INT) + CAST(schedule_r_present AS INT)) AS recomputed_sum
FROM {{ ref('rpt_form_schedule_coverage') }}
WHERE total_schedules_attached_count <>
      (CAST(schedule_a_present AS INT) + CAST(schedule_b_present AS INT) +
       CAST(schedule_c_present AS INT) + CAST(schedule_d_present AS INT) +
       CAST(schedule_e_present AS INT) + CAST(schedule_f_present AS INT) +
       CAST(schedule_g_present AS INT) + CAST(schedule_h_present AS INT) +
       CAST(schedule_i_present AS INT) + CAST(schedule_j_present AS INT) +
       CAST(schedule_k_present AS INT) + CAST(schedule_l_present AS INT) +
       CAST(schedule_m_present AS INT) + CAST(schedule_n_present AS INT) +
       CAST(schedule_o_present AS INT) + CAST(schedule_r_present AS INT))
