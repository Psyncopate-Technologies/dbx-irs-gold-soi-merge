-- Fails if any 990-EZ filing in int_filing_dedup has no corresponding row in
-- enr_affiliate_filing. Catches a silent DROP of EZ rows in the UNION.
select d.ein, d.tax_year, d.form_type
from {{ ref('int_filing_dedup') }} d
left join {{ ref('enr_affiliate_filing') }} f
    on  d.ein       = f.ein
    and d.tax_year  = f.tax_year
    and d.form_type = f.form_type
where d.form_type = '990EZ'
  and f.ein is null
