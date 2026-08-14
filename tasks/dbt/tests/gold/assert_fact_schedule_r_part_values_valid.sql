-- Fails if schedule_r_part contains any value outside the five valid Schedule R parts.
-- Parts I-V are the only sections of Schedule R — any other value indicates
-- a parsing or union logic error in the silver enr_affiliate_schedule_r model.
select
    ein,
    tax_year,
    schedule_r_part
from {{ ref('fact_filing_schedule_r_related') }}
where schedule_r_part not in (
    'I - Disregarded Entities',
    'II - Related Tax-Exempt Organizations',
    'III - Related Taxable Partnerships',
    'IV - Related Taxable Corporations/Trusts',
    'V - Transactions with Related Organizations'
)
