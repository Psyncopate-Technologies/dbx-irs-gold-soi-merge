-- Fails if any expense composition % is outside 0-100.
{{ config(severity='warn') }}

SELECT ein, tax_year,
       program_expense_percentage,
       management_general_expense_percentage,
       fundraising_expense_percentage
FROM {{ ref('rpt_total_expense_dashboard') }}
WHERE (program_expense_percentage IS NOT NULL
       AND (program_expense_percentage < 0 OR program_expense_percentage > 100))
   OR (management_general_expense_percentage IS NOT NULL
       AND (management_general_expense_percentage < 0 OR management_general_expense_percentage > 100))
   OR (fundraising_expense_percentage IS NOT NULL
       AND (fundraising_expense_percentage < 0 OR fundraising_expense_percentage > 100))
