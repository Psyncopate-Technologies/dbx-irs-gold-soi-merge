-- Warns if Part IX functional expense components do not sum to the total within $1.
-- For 990 filers: program + management_general + fundraising must equal total (col A Line 25).
-- Tolerance of $1 accommodates integer rounding in IRS XML source data.
-- Severity: warn — IRS source data contains a small number of filers with genuine
-- reconciliation gaps; these are data quality issues in the filing, not pipeline bugs.
{{ config(severity='warn') }}
select
    ein,
    tax_year,
    form_type,
    total_functional_expenses_prog_amt,
    total_functional_expenses_mg_amt,
    total_functional_expenses_fr_amt,
    total_functional_expenses_total_amt,
    (total_functional_expenses_prog_amt
     + total_functional_expenses_mg_amt
     + total_functional_expenses_fr_amt) as computed_total
from {{ ref('fact_filing') }}
where form_type = '990'
    and total_functional_expenses_total_amt is not null
    and total_functional_expenses_prog_amt  is not null
    and total_functional_expenses_mg_amt    is not null
    and total_functional_expenses_fr_amt    is not null
    and abs(
          (total_functional_expenses_prog_amt
           + total_functional_expenses_mg_amt
           + total_functional_expenses_fr_amt)
          - total_functional_expenses_total_amt
        ) > 1
