-- Fails if schedule_r_row_hash is not unique in fact_filing_schedule_r_related.
-- schedule_r_row_hash is a surrogate merge key from Silver, unique per
-- (filing, schedule_r_part, row). Duplicates here mean the silver hash or
-- union logic has produced collisions.
select
    schedule_r_row_hash,
    count(*) as cnt
from {{ ref('fact_filing_schedule_r_related') }}
group by schedule_r_row_hash
having cnt > 1
