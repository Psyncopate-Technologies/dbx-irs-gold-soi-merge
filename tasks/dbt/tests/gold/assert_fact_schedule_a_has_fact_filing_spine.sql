-- Fails if any (ein, tax_year, form_type) in fact_filing_schedule_a_support
-- has no corresponding row in fact_filing.
-- Schedule A rows must be anchored to a spine filing; orphans indicate
-- a join failure or out-of-order gold pipeline run.
select
    s.ein,
    s.tax_year,
    s.form_type
from {{ ref('fact_filing_schedule_a_support') }} s
left join {{ ref('fact_filing') }} f
    on  s.ein      = f.ein
    and s.tax_year = f.tax_year
    and s.form_type = f.form_type
where f.ein is null
