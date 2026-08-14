-- Fails if total_compensation_amt != sum of D + E + F components.
-- (D = reportable_comp_from_org, E = reportable_comp_from_rltd_org, F = other_compensation)
SELECT ein, tax_year, officer_row_hash,
       total_compensation_amt,
       (COALESCE(reportable_comp_from_org_amt, 0)
        + COALESCE(reportable_comp_from_rltd_org_amt, 0)
        + COALESCE(other_compensation_amt, 0)) AS recomputed
FROM {{ ref('fact_filing_officer_compensation') }}
WHERE total_compensation_amt IS NOT NULL
  AND ABS(total_compensation_amt
          - (COALESCE(reportable_comp_from_org_amt, 0)
             + COALESCE(reportable_comp_from_rltd_org_amt, 0)
             + COALESCE(other_compensation_amt, 0))) > 0.01
