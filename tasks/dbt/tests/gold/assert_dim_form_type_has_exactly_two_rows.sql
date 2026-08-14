-- Fails if dim_form_type does not contain exactly the two expected rows:
-- '990' (Form 990) and '990EZ' (Form 990-EZ).
-- Catches accidental deletions or duplicate inserts in the static VALUES block.
select
    count(*)          as actual_row_count,
    2                 as expected_row_count,
    collect_set(form_type) as form_types_found
from {{ ref('dim_form_type') }}
having count(*) != 2
    or not array_contains(collect_set(form_type), '990')
    or not array_contains(collect_set(form_type), '990EZ')
