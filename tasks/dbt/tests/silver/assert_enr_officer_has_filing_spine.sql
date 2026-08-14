-- Fails if any officer row has no matching row in enr_affiliate_filing.
select o.ein, o.tax_year, o.form_type, o.person_nm, o.title_txt
from {{ ref('enr_affiliate_officer') }} o
left join {{ ref('enr_affiliate_filing') }} f
    on  o.ein       = f.ein
    and o.tax_year  = f.tax_year
    and o.form_type = f.form_type
where f.ein is null
