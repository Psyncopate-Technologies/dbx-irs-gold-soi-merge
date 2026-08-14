-- Fails if any officer_row_hash appears more than once, indicating duplicate rows
-- or a hash collision across different officer records.
select officer_row_hash, count(*) as cnt
from {{ ref('enr_affiliate_officer') }}
group by officer_row_hash
having count(*) > 1
