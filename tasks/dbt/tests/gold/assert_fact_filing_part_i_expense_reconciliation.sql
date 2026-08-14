-- Warns if Part I L18 total expenses doesn't equal the sum of L13+L14+L15+L16a+L17
-- (with $1 tolerance). L16a (professional fundraising fees) is the Part I addend;
-- L16b is an informational cross-reference to Part IX col D and is NOT added into L18.
-- Severity: warn — a small number of IRS filings have genuine reconciliation gaps
-- in the source data; these are filer errors, not pipeline bugs.
{{ config(severity='warn') }}


SELECT
    ein, tax_year, form_type,
    cy_total_expenses_amt,
    (COALESCE(cy_grants_and_similar_paid_amt, 0)
     + COALESCE(cy_benefits_paid_to_members_amt, 0)
     + COALESCE(cy_salaries_comp_emp_bnft_paid_amt, 0)
     + COALESCE(cy_total_prof_fndrsng_expns_amt, 0)     -- L16a
     + COALESCE(cy_other_expenses_amt, 0)) AS recomputed_total,
    cy_grants_and_similar_paid_amt,
    cy_benefits_paid_to_members_amt,
    cy_salaries_comp_emp_bnft_paid_amt,
    cy_total_prof_fndrsng_expns_amt,                    -- L16a
    cy_other_expenses_amt
FROM {{ ref('fact_filing') }}
WHERE cy_total_expenses_amt IS NOT NULL
  AND ABS(cy_total_expenses_amt
          - (COALESCE(cy_grants_and_similar_paid_amt, 0)
             + COALESCE(cy_benefits_paid_to_members_amt, 0)
             + COALESCE(cy_salaries_comp_emp_bnft_paid_amt, 0)
             + COALESCE(cy_total_prof_fndrsng_expns_amt, 0)   -- L16a
             + COALESCE(cy_other_expenses_amt, 0))) > 1
