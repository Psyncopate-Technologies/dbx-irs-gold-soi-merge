{{ config(severity='warn') }}
-- Fails if tax_period_end is before tax_period_begin on any Form 990 filing.
-- Catches transposed dates or malformed XML header values.
select ein, tax_year, tax_period_begin, tax_period_end
from {{ ref('stg_form990_filing') }}
where tax_period_end < tax_period_begin
