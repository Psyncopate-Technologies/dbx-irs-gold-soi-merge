-- Fails if any ein is not exactly 9 digits (no dashes, no letters).
SELECT ein FROM {{ ref('dim_affiliate') }}
WHERE ein IS NOT NULL AND ein NOT RLIKE '^[0-9]{9}$'
