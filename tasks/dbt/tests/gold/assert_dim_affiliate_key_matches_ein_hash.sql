-- Fails if affiliate_key does not equal abs(xxhash64(ein)) for any row.
-- Validates that the surrogate key in dim_affiliate is computed correctly
-- and has not drifted from the model definition.
select
    ein,
    affiliate_key         as actual_key,
    abs(xxhash64(ein))    as expected_key
from {{ ref('dim_affiliate') }}
where affiliate_key != abs(xxhash64(ein))
