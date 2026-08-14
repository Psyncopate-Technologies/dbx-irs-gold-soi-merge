-- Fails if (ein, tax_year, form_type) is not unique in rpt_total_revenue_dashboard.
-- The report is built directly from fact_filing which is already unique at this grain;
-- duplicates here would indicate an unintended fan-out in the report CTE.
select
    ein,
    tax_year,
    form_type,
    count(*) as cnt
from {{ ref('rpt_total_revenue_dashboard') }}
group by ein, tax_year, form_type
having cnt > 1
