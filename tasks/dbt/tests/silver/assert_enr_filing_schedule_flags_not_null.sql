-- Fails if any schedule presence flag is NULL in enr_affiliate_filing.
-- These are derived from IS NOT NULL expressions and should always be true/false.
select ein, tax_year, form_type
from {{ ref('enr_affiliate_filing') }}
where schedule_a_present is null
   or schedule_b_present is null
   or schedule_c_present is null
   or schedule_d_present is null
   or schedule_f_present is null
   or schedule_g_present is null
   or schedule_i_present is null
   or schedule_j_present is null
   or schedule_k_present is null
   or schedule_l_present is null
   or schedule_m_present is null
   or schedule_o_present is null
   or schedule_r_present is null
