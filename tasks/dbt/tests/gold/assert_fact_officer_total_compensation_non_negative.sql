-- Fails if total_compensation_amt is negative for any officer row.
-- Part VII Section A compensation is publicly disclosed and should always be >= 0;
-- negative values indicate a sign error or malformed XML in the bronze layer.
select
    ein,
    tax_year,
    form_type,
    officer_name,
    total_compensation_amt
from {{ ref('fact_filing_officer_compensation') }}
where total_compensation_amt is not null
    and total_compensation_amt < 0
