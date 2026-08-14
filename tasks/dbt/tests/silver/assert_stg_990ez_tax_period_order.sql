{{ config(severity='warn') }}
-- Fails if tax_period_end is before tax_period_begin on any Form 990-EZ filing.
select ein, tax_year, tax_period_begin, tax_period_end
from {{ ref('stg_form990ez_filing') }}
where tax_period_end < tax_period_begin
