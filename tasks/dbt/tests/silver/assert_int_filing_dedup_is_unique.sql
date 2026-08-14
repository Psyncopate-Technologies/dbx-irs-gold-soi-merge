-- Fails if any (ein, tax_year) combination appears more than once.
-- The model collapses 990 vs 990EZ competition to one row per affiliate per year,
-- so the grain is (ein, tax_year) — not (ein, tax_year, form_type).
select ein, tax_year, count(*) as cnt
from {{ ref('int_filing_dedup') }}
group by ein, tax_year
having cnt > 1
