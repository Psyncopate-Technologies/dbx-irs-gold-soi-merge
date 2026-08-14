-- Fails if any (ein, tax_year, form_type) combination appears more than once.
select ein, tax_year, form_type, count(*) as cnt
from {{ ref('enr_affiliate_financial_summary') }}
group by ein, tax_year, form_type
having cnt > 1
