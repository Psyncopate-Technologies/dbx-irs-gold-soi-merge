-- Fails if grants composition percentages are outside 0-100.
{{ config(severity='warn') }}
SELECT ein, tax_year,
       government_grants_percentage_of_contributions,
       government_grants_percentage_of_revenue
FROM {{ ref('rpt_government_grants_dashboard') }}
WHERE (government_grants_percentage_of_contributions IS NOT NULL
       AND (government_grants_percentage_of_contributions < 0
            OR government_grants_percentage_of_contributions > 100))
   OR (government_grants_percentage_of_revenue IS NOT NULL
       AND (government_grants_percentage_of_revenue < 0
            OR government_grants_percentage_of_revenue > 100))
