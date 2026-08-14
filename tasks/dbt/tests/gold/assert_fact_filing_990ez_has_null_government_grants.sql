-- Fails if any 990-EZ filing has a non-null government_grants_amt.
-- Part VIII (which carries government grants on Line 1e) is not produced on Form 990-EZ.
-- A non-null value for an EZ row would indicate a cross-form mapping error in silver.
select
    ein,
    tax_year,
    form_type,
    government_grants_amt
from {{ ref('fact_filing') }}
where form_type = '990EZ'
    and government_grants_amt is not null
