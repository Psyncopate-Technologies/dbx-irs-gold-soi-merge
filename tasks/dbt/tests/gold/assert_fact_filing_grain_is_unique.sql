-- Fails if (ein, tax_year, form_type) is not unique in fact_filing.
-- Duplicate grain rows would double-count revenue and expense metrics in all downstream reports.
select
    ein,
    tax_year,
    form_type,
    count(*) as cnt
from {{ ref('fact_filing') }}
group by ein, tax_year, form_type
having cnt > 1
