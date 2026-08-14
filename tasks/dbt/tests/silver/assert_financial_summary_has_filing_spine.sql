-- Fails if any row in enr_affiliate_financial_summary has no matching row
-- in enr_affiliate_filing. Orphaned financial rows indicate a broken join or filter.
select f.ein, f.tax_year, f.form_type
from {{ ref('enr_affiliate_financial_summary') }} f
left join {{ ref('enr_affiliate_filing') }} s
    on  f.ein       = s.ein
    and f.tax_year  = s.tax_year
    and f.form_type = s.form_type
where s.ein is null
