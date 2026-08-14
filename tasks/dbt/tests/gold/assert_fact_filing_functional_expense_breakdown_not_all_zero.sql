{{ config(severity='warn') }}
-- Fails if a filing has a non-zero total_functional_expenses_total_amt but all three
-- breakdown columns (program, management & general, fundraising) are zero or null.
-- This indicates the filer entered 0 for every breakdown column despite reporting a
-- non-zero total — a known source data quality issue (see docs/functional_expense_gaps_analysis.md).
select
    ein,
    tax_year,
    form_type,
    total_functional_expenses_total_amt,
    total_functional_expenses_prog_amt,
    total_functional_expenses_mg_amt,
    total_functional_expenses_fr_amt
from {{ ref('fact_filing') }}
where form_type = '990'
  and total_functional_expenses_total_amt > 0
  and coalesce(total_functional_expenses_prog_amt, 0) = 0
  and coalesce(total_functional_expenses_mg_amt,  0) = 0
  and coalesce(total_functional_expenses_fr_amt,  0) = 0
