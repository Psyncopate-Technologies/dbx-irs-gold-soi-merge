{{
    config(
        materialized = 'table',
        schema       = 'silver',
    )
}}

with all_filings as (

    select
        ein,
        tax_year,
        form_type,
        amended_return_ind      as is_amended,
        _return_timestamp,
        _bronze_ingested_at,
        _source_file,
        _run_id,
        _bronze_schema_version
    from {{ ref('stg_form990_filing') }}

    union all

    select
        ein,
        tax_year,
        form_type,
        amended_return_ind      as is_amended,
        _return_timestamp,
        _bronze_ingested_at,
        _source_file,
        _run_id,
        _bronze_schema_version
    from {{ ref('stg_form990ez_filing') }}

),

-- Step 1: pick the best row within each form type (amendment + recency).
ranked as (

    select
        *,
        row_number() over (
            partition by ein, tax_year, form_type
            order by
                is_amended          desc,
                _return_timestamp   desc,
                _bronze_ingested_at desc,
                _source_file        desc
        ) as _row_num

    from all_filings

),

per_form_winner as (

    select * from ranked where _row_num = 1

),

-- Step 2: when a 990 and a 990EZ coexist for the same (ein, tax_year) — e.g. an
-- affiliate filed 990EZ, cancelled it, then filed a full 990 — the 990 supersedes
-- the 990EZ entirely.  _return_timestamp is a secondary tiebreaker only; 990 wins
-- regardless of filing date.
cross_form_ranked as (

    select
        *,
        row_number() over (
            partition by ein, tax_year
            order by
                case form_type
                    when '990'   then 1
                    when '990EZ' then 2
                    else              3
                end,
                _return_timestamp   desc,
                _bronze_ingested_at desc,
                _source_file        desc
        ) as _cross_form_row_num

    from per_form_winner

)

select
    ein,
    tax_year,
    form_type,
    is_amended,
    _return_timestamp,
    _bronze_ingested_at,
    _source_file,
    _run_id,
    _bronze_schema_version
from cross_form_ranked
where _cross_form_row_num = 1
