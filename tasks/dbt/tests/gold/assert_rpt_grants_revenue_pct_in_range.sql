{{ config(severity='warn') }}
-- Fails if government_grants_percentage_of_revenue is outside [0, 100] for
-- rows where grants_pct_revenue_quality = 'ok'.
-- When quality is 'ok' the percentage is guaranteed valid by the validated
-- CTE in rpt_government_grants_dashboard — any out-of-range value here
-- indicates a logic error in that CTE.
select
    ein,
    tax_year,
    form_type,
    government_grants_percentage_of_revenue,
    grants_pct_revenue_quality
from {{ ref('rpt_government_grants_dashboard') }}
where grants_pct_revenue_quality = 'ok'
  and government_grants_percentage_of_revenue is not null
  and (government_grants_percentage_of_revenue < 0 or government_grants_percentage_of_revenue > 100)
