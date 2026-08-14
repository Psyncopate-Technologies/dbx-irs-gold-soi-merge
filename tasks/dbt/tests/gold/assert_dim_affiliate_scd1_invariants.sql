-- Warns if dim_affiliate rows have a non-NULL valid_to, which would indicate
-- SCD Type 2 end-dates have been introduced. valid_from carries real dates from
-- the master_affiliates seed for HFHI affiliates (not a '1900-01-01' placeholder),
-- so only valid_to is checked here as the SCD2 migration trigger.
{{ config(severity='warn') }}
SELECT ein, valid_from, valid_to
FROM {{ ref('dim_affiliate') }}
WHERE valid_to IS NOT NULL
