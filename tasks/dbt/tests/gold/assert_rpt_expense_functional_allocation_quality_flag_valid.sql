-- Warns if expense_composition_quality contains unexpected values.
-- The six valid tiers are: no_total, negative_breakdown, breakdowns_missing,
-- breakdowns_exceed_total, ok, breakdowns_partial. Any other value (including
-- NULL) indicates a CASE gap in rpt_total_expense_dashboard.
-- Severity: warn — unexpected flags surface in CI without blocking the pipeline.
{{ config(severity='warn') }}

select
    ein,
    tax_year,
    form_type,
    expense_composition_quality
from {{ ref('rpt_total_expense_dashboard') }}
where expense_composition_quality not in (
    'no_total',
    'negative_breakdown',
    'breakdowns_missing',
    'breakdowns_exceed_total',
    'ok',
    'breakdowns_partial'
)
   or expense_composition_quality is null
