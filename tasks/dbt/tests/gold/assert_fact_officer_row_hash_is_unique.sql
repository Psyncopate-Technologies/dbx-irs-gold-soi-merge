-- Fails if officer_row_hash is not unique in fact_filing_officer_compensation.
-- officer_row_hash is a surrogate merge key from Silver, unique per (filing, officer).
-- Duplicates here mean the silver dedup or hash logic has broken.
select
    officer_row_hash,
    count(*) as cnt
from {{ ref('fact_filing_officer_compensation') }}
group by officer_row_hash
having cnt > 1
