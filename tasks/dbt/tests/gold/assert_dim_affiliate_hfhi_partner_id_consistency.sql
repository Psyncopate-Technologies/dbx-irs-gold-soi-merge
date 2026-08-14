-- Fails if hfhi_partner_id presence doesn't match is_hfhi_affiliate flag.
-- HFHI affiliates SHOULD have a partner_id; non-affiliates should NOT.
-- A mismatch indicates the seed join or COALESCE logic in dim_affiliate has drifted.
SELECT ein, is_hfhi_affiliate, hfhi_partner_id
FROM {{ ref('dim_affiliate') }}
WHERE (is_hfhi_affiliate = TRUE  AND hfhi_partner_id IS NULL)
   OR (is_hfhi_affiliate = FALSE AND hfhi_partner_id IS NOT NULL)
