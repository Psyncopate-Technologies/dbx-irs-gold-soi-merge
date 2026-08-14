-- Fails if any row flagged as is_hfhi_affiliate = true is missing a partner ID.
-- Indicates a broken join between enr_affiliate_filing and master_affiliates.
select * from {{ ref('enr_affiliate_filing') }}
where is_hfhi_affiliate = true
  and hfhi_partner_id is null
