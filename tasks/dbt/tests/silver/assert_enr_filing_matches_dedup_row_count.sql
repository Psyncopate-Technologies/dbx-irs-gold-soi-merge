-- Fails if enr_affiliate_filing has a different row count from int_filing_dedup.
-- The INNER JOIN means every deduped filing must produce exactly one spine row.
with enr_count as (
    select count(*) as cnt from {{ ref('enr_affiliate_filing') }}
),
dedup_count as (
    select count(*) as cnt from {{ ref('int_filing_dedup') }}
)
select
    e.cnt as enr_affiliate_filing_count,
    d.cnt as int_filing_dedup_count
from enr_count   e
cross join dedup_count d
where e.cnt != d.cnt
