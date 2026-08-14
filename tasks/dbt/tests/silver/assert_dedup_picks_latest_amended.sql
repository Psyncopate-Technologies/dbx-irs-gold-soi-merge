-- Mirrors the ROW_NUMBER() logic in int_filing_dedup.
-- Fails if the resolved row is not the amended record with the
-- latest _return_timestamp when one exists in bronze.

with all_bronze_filings as (

    select
        ein,
        tax_year,
        '990'                        as form_type,
        is_amended,
        cast(return_ts as timestamp) as return_timestamp,
        _source_file
    from {{ source('bronze', 'form_990_raw') }}

    union all

    select
        ein,
        tax_year,
        '990EZ'                      as form_type,
        is_amended,
        cast(return_ts as timestamp) as return_timestamp,
        _source_file
    from {{ source('bronze', 'form_990ez_raw') }}

),

-- For each key: what is the latest timestamp among amended records?
expected_winner as (

    select
        ein,
        tax_year,
        form_type,
        max(return_timestamp) as latest_amended_ts
    from all_bronze_filings
    where is_amended = true
    group by ein, tax_year, form_type

)

-- Fail rows where int_filing_dedup resolved to something other than
-- the latest amended record for that key.
select
    d.ein,
    d.tax_year,
    d.form_type,
    d.is_amended            as dedup_is_amended,
    d._return_timestamp     as dedup_return_timestamp,
    e.latest_amended_ts     as expected_return_timestamp
from {{ ref('int_filing_dedup') }} d
inner join expected_winner e
    on  d.ein       = e.ein
    and d.tax_year  = e.tax_year
    and d.form_type = e.form_type
where
    -- picked a non-amended record despite an amended one existing
    d.is_amended = false
    or
    -- picked an amended record but not the latest one by return_timestamp
    d._return_timestamp < e.latest_amended_ts
