{{ config(severity='warn') }}
-- Fails if total_compensation_amt is negative.
-- The column is computed as COALESCE(D,0) + COALESCE(E,0) + COALESCE(F,0)
-- so it should never be negative unless a source amount is negative.
select ein, tax_year, person_nm, title_txt, total_compensation_amt
from {{ ref('enr_affiliate_officer') }}
where total_compensation_amt < 0
