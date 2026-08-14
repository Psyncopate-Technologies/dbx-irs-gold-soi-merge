{{ config(severity='warn') }}
-- Fails if any 990-EZ row in enr_affiliate_filing has a non-null value in a
-- column that only exists on the full 990 form and should always be NULL for EZ.
select ein, tax_year, form_type
from {{ ref('enr_affiliate_filing') }}
where form_type = '990EZ'
  and (
      gross_receipts_amt                      is not null
   or voting_members_governing_body_cnt       is not null
   or voting_members_independent_cnt          is not null
   or total_employee_cnt                      is not null
   or total_volunteers_cnt                    is not null
   or cy_total_prof_fndrsng_expns_amt         is not null
   or cy_total_fundraising_expense_amt        is not null
   or total_assets_boy_amt                    is not null
   or total_liabilities_boy_amt               is not null
   or net_assets_or_fund_balances_boy_amt     is not null
  )
