-- Fails if any schedule R row has no matching row in enr_affiliate_filing.
select s.ein, s.tax_year, s.form_type, s.schedule_r_part, s.related_entity_name
from {{ ref('enr_affiliate_schedule_r') }} s
left join {{ ref('enr_affiliate_filing') }} f
    on  s.ein       = f.ein
    and s.tax_year  = f.tax_year
    and s.form_type = f.form_type
where f.ein is null
