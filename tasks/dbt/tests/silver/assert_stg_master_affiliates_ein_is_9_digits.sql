-- Fails if any normalised EIN is not exactly 9 numeric digits.
-- Catches malformed EINs that passed the hyphen-removal step.
select * from {{ ref('stg_master_affiliates') }}
where length(affiliate_ein) != 9
   or affiliate_ein rlike '[^0-9]'
