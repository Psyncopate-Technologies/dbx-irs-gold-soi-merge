{{ config(severity='warn') }}
-- Fails if tax_year is outside the plausible IRS e-filing range.
-- IRS bulk e-filing starts from 2009; upper bound is next calendar year.
select ein, tax_year, tax_period_begin, tax_period_end
from {{ ref('stg_form990ez_filing') }}
where tax_year < 2009
   or tax_year > year(current_date()) + 1
