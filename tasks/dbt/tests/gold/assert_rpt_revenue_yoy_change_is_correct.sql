-- Fails if yoy_revenue_change_amount != current - prior where both are non-null.
-- Validates the arithmetic in rpt_total_revenue_dashboard; a mismatch would
-- silently surface incorrect YoY deltas on the revenue dashboard.
select
    ein,
    tax_year,
    form_type,
    current_year_total_revenue_amount,
    prior_year_total_revenue_amount,
    yoy_revenue_change_amount,
    (current_year_total_revenue_amount - prior_year_total_revenue_amount) as expected_yoy_change
from {{ ref('rpt_total_revenue_dashboard') }}
where current_year_total_revenue_amount is not null
    and prior_year_total_revenue_amount is not null
    and yoy_revenue_change_amount != (current_year_total_revenue_amount - prior_year_total_revenue_amount)
