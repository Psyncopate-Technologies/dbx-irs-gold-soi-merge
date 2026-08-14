-- Fails if amended_return_ind in enr_affiliate_filing disagrees with
-- is_amended in int_filing_dedup for the same filing.
-- A mismatch means the INNER JOIN picked the wrong source row.
select
    f.ein,
    f.tax_year,
    f.form_type,
    f.amended_return_ind    as filing_amended_flag,
    d.is_amended            as dedup_amended_flag
from {{ ref('enr_affiliate_filing') }} f
inner join {{ ref('int_filing_dedup') }} d
    on  f.ein       = d.ein
    and f.tax_year  = d.tax_year
    and f.form_type = d.form_type
where f.amended_return_ind != d.is_amended
