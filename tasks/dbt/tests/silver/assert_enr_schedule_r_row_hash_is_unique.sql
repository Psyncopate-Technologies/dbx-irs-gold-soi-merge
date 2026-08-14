-- Fails if any schedule_r_row_hash appears more than once, indicating duplicate rows
-- or a hash collision across different related entity records.
select schedule_r_row_hash, count(*) as cnt
from {{ ref('enr_affiliate_schedule_r') }}
group by schedule_r_row_hash
having count(*) > 1
