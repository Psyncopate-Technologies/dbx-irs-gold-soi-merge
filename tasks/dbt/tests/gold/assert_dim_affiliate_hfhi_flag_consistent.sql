-- Fails if is_hfhi_affiliate and hfhi_partner_id are inconsistent.
-- Rule: is_hfhi_affiliate = TRUE iff hfhi_partner_id is not null.
-- A mismatch indicates the seed join or COALESCE logic in dim_affiliate has drifted.
select
    ein,
    is_hfhi_affiliate,
    hfhi_partner_id
from {{ ref('dim_affiliate') }}
where
    (is_hfhi_affiliate = true  and hfhi_partner_id is null)
    or (is_hfhi_affiliate = false and hfhi_partner_id is not null)
