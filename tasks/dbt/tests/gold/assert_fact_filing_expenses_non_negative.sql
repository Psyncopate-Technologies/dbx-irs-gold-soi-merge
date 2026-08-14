-- Fails if cy_total_expenses_amt is negative for any filing.
-- IRS Part I Line 18 total expenses must be >= 0; negative values indicate
-- a sign error in the silver transformation or malformed source XML.
select
    ein,
    tax_year,
    form_type,
    cy_total_expenses_amt
from {{ ref('fact_filing') }}
where cy_total_expenses_amt is not null
    and cy_total_expenses_amt < 0
