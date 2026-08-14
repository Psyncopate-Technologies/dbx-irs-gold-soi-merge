{{ config(severity='warn') }}
-- Fails if any 990-EZ row in enr_affiliate_filing has all shared revenue/expense
-- columns null. At least one of total_revenue or total_expenses should be present
-- for a structurally valid EZ filing — all null suggests a bad JSON path.
select ein, tax_year, form_type
from {{ ref('enr_affiliate_filing') }}
where form_type = '990EZ'
  and cy_total_revenue_amt       is null
  and cy_total_expenses_amt      is null
  and cy_contributions_grants_amt is null
