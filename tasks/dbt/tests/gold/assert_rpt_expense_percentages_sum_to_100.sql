-- Fails if functional expense percentages do not sum to ~100% for 990 filers.
-- For rows where all three component percentages (program, management_general,
-- fundraising) are non-null, their sum must be within 0.5% of 100.
-- A larger deviation indicates a calculation error in rpt_total_expense_dashboard
-- or a source data issue in Part IX.
select
    ein,
    tax_year,
    form_type,
    program_expense_percentage,
    management_general_expense_percentage,
    fundraising_expense_percentage,
    (program_expense_percentage
     + management_general_expense_percentage
     + fundraising_expense_percentage) as pct_sum
from {{ ref('rpt_total_expense_dashboard') }}
where form_type = '990'
    and program_expense_percentage            is not null
    and management_general_expense_percentage is not null
    and fundraising_expense_percentage        is not null
    and abs(
          (program_expense_percentage
           + management_general_expense_percentage
           + fundraising_expense_percentage)
          - 100.0
        ) > 0.5
