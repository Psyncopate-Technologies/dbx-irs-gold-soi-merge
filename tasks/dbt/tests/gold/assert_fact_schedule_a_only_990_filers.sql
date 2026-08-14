-- Fails if any row in fact_filing_schedule_a_support has form_type != '990'.
-- Schedule A (Public Charity Status and Public Support) is only attached to
-- Form 990 — it is not produced on Form 990-EZ. Any EZ row here signals
-- a source mapping error.
select
    ein,
    tax_year,
    form_type
from {{ ref('fact_filing_schedule_a_support') }}
where form_type != '990'
