-- Fails if an HFHI affiliate filing a Form 990 is missing Schedule A.
-- All HFHI affiliates are public charities and are required to attach Schedule A.
select ein, tax_year, form_type
from {{ ref('enr_affiliate_filing') }}
where is_hfhi_affiliate = true
  and form_type         = '990'
  and schedule_a_present = false
