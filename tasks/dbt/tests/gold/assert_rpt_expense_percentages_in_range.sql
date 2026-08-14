-- Fails if any individual expense composition percentage is outside [0, 100]
-- for rows where expense_composition_quality indicates math-reconciled data.
-- Percentages are only populated for Complete / Two Functions Only / Single Function Only.
select
    ein,
    tax_year,
    form_type,
    program_expense_percentage,
    management_general_expense_percentage,
    fundraising_expense_percentage,
    expense_composition_quality
from {{ ref('rpt_total_expense_dashboard') }}
where expense_composition_quality in ('Complete', 'Two Functions Only', 'Single Function Only')
  and (
        (program_expense_percentage            is not null and (program_expense_percentage            < 0 or program_expense_percentage            > 100))
     or (management_general_expense_percentage is not null and (management_general_expense_percentage < 0 or management_general_expense_percentage > 100))
     or (fundraising_expense_percentage        is not null and (fundraising_expense_percentage        < 0 or fundraising_expense_percentage        > 100))
  )
